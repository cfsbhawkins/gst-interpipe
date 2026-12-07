/* GStreamer
 * Copyright (C) 2013-2016 Michael Grüner <michael.gruner@ridgerun.com>
 * Copyright (C) 2016 Carlos Rodriguez <carlos.rodriguez@ridgerun.com>
 * Copyright (C) 2016 Erick Arroyo <erick.arroyo@ridgerun.com>
 * Copyright (C) 2016 Marco Madrigal <marco.madrigal@ridgerun.com>
 *
 * This file is part of gst-interpipe-1.0
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Library General Public
 * License as published by the Free Software Foundation; either
 * version 2 of the License, or (at your option) any later version.
 *
 * This library is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * Library General Public License for more details.
 *
 * You should have received a copy of the GNU Library General Public
 * License along with this library; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

#ifdef HAVE_CONFIG_H
#include "config.h"
#endif

#include <gst/gst.h>
#include <string.h>

#include "gstinterpipe.h"

/**
 * SECTION:gstinterpipe
 *
 * GstInterpipe Core handling inter pipeline communication. 
 */

GST_DEBUG_CATEGORY (gst_inter_pipe_debug);
#define GST_CAT_DEFAULT gst_inter_pipe_debug

typedef struct _GstInterPipeListenerPriv GstInterPipeListenerPriv;
struct _GstInterPipeListenerPriv
{
  /* The listener itself, which is also the table key. It is a borrowed
   * pointer, valid for as long as the entry exists and the listeners lock is
   * held: a listener leaves the registry when it stops, and its finalize
   * leaves again before any of its memory is released. */
  GstInterPipeIListener *listener;
  /* Taken as a strong reference before calling into the listener, so a
   * listener that is already being destroyed is skipped rather than called. */
  GWeakRef ref;
  /* Owned copy of the name of the node this listener is attached to, or NULL
   * while it is waiting for its node to appear. Kept here so it never depends
   * on the listener's own listen-to string staying alive (which a concurrent
   * property set could free). */
  gchar *listen_to;
};

typedef struct _GstInterPipeNodePriv GstInterPipeNodePriv;
struct _GstInterPipeNodePriv
{
  /* The node, for identity only: it says whose entry this is without
   * touching the node. */
  GstInterPipeINode *node;
  /* Used to hand out the node, so a lookup can never resurrect a node that
   * is being finalized. See gst_inter_pipe_get_node. */
  GWeakRef ref;
};

typedef gboolean (*GstInterPipeNotify) (GstInterPipeIListener * listener,
    const gchar * node_name);

/* Global mutexes for singletons */
static GRecMutex listeners_mutex;
static GMutex nodes_mutex;

static GHashTable *gst_inter_pipe_get_listeners ();
static GHashTable *gst_inter_pipe_get_nodes ();

static void
gst_inter_pipe_listener_priv_free (gpointer data)
{
  GstInterPipeListenerPriv *listener_priv = data;

  g_weak_ref_clear (&listener_priv->ref);
  g_free (listener_priv->listen_to);
  g_free (listener_priv);
}

static GHashTable *
gst_inter_pipe_get_listeners (void)
{
  /* The listeners singleton */
  static GHashTable *gst_inter_pipe_listeners = NULL;

  if (!gst_inter_pipe_listeners) {
    /* Keyed by the listener itself rather than by its name. Element names are
     * only unique inside one bin, so two listeners in different pipelines may
     * share a name, and a name can change; neither may make one listener
     * answer for another. */
    gst_inter_pipe_listeners =
        g_hash_table_new_full (g_direct_hash, g_direct_equal, NULL,
        gst_inter_pipe_listener_priv_free);
  }
  return gst_inter_pipe_listeners;
}

static void
gst_inter_pipe_node_priv_free (gpointer data)
{
  GstInterPipeNodePriv *node_priv = data;

  g_weak_ref_clear (&node_priv->ref);
  g_free (node_priv);
}

static GHashTable *
gst_inter_pipe_get_nodes (void)
{
  /* The nodes singleton */
  static GHashTable *gst_inter_pipe_nodes = NULL;

  if (!gst_inter_pipe_nodes) {
    /* Own the key strings so the table never depends on the node's name
     * outliving its entry. Values hold a GWeakRef (not a borrowed strong
     * pointer) so a lookup can never resurrect a finalizing node — see
     * gst_inter_pipe_get_node. */
    gst_inter_pipe_nodes =
        g_hash_table_new_full (g_str_hash, g_str_equal, g_free,
        gst_inter_pipe_node_priv_free);
  }
  return gst_inter_pipe_nodes;
}

GstInterPipeINode *
gst_inter_pipe_get_node (const gchar * node_name)
{
  GHashTable *nodes;
  GstInterPipeNodePriv *node_priv;
  GstInterPipeINode *value = NULL;

  g_return_val_if_fail (node_name != NULL, NULL);

  g_mutex_lock (&nodes_mutex);
  nodes = gst_inter_pipe_get_nodes ();

  /* The table holds a GWeakRef, not a borrowed strong pointer. g_weak_ref_get
   * atomically returns a new strong reference, or NULL if the node has already
   * reached refcount 0 / is being finalized. A plain gst_object_ref on a
   * borrowed pointer could instead *resurrect* a node that gstd is concurrently
   * tearing down (refcount 0 -> 1 -> 0 = double finalize), after which gstd's
   * own set_state/bin_remove would operate on freed memory and trip the
   * GST_IS_ELEMENT cast assertions. */
  node_priv = g_hash_table_lookup (nodes, node_name);
  if (node_priv)
    value = (GstInterPipeINode *) g_weak_ref_get (&node_priv->ref);
  g_mutex_unlock (&nodes_mutex);

  return value;
}

/* Detach a listener from the node it is attached to, if any. The listener
 * stays registered. Call with the listeners lock held. */
static void
gst_inter_pipe_detach_listener (GstInterPipeListenerPriv * listener_priv)
{
  GstInterPipeINode *node;

  if (!listener_priv->listen_to)
    return;

  node = gst_inter_pipe_get_node (listener_priv->listen_to);
  if (node) {
    if (!gst_inter_pipe_inode_remove_listener (node, listener_priv->listener))
      GST_WARNING ("Node %s did not have the listener that is leaving it",
          listener_priv->listen_to);
    gst_object_unref (node);
  } else {
    /* A node is only unreachable while it is still registered when it is
     * being destroyed. It drops its listener list with it and leaves the
     * registry from its finalize, so there is nothing to undo on the node. */
    GST_INFO ("Node %s is going away, nothing to detach from",
        listener_priv->listen_to);
  }

  g_free (listener_priv->listen_to);
  listener_priv->listen_to = NULL;
}

gboolean
gst_inter_pipe_listen_node (GstInterPipeIListener * listener,
    const gchar * node_name)
{
  GstInterPipeINode *node;
  GstInterPipeListenerPriv *listener_priv;
  GHashTable *listeners;
  const gchar *listener_name;
  gboolean priv_is_new = FALSE;

  g_return_val_if_fail (listener != NULL, FALSE);
  g_return_val_if_fail (node_name != NULL, FALSE);

  g_rec_mutex_lock (&listeners_mutex);

  listeners = gst_inter_pipe_get_listeners ();
  listener_name = gst_inter_pipe_ilistener_get_name (listener);

  GST_INFO ("listener %s listen to node %s", listener_name, node_name);
  listener_priv = g_hash_table_lookup (listeners, listener);
  if (listener_priv) {
    if (!g_strcmp0 (listener_priv->listen_to, node_name))
      goto already_listen;

    gst_inter_pipe_detach_listener (listener_priv);
  } else {
    listener_priv = g_new0 (GstInterPipeListenerPriv, 1);
    listener_priv->listener = listener;
    g_weak_ref_init (&listener_priv->ref, listener);
    priv_is_new = TRUE;
  }

  GST_INFO ("Adding new listener %s to node %s", listener_name, node_name);

  node = gst_inter_pipe_get_node (node_name);

  /* If the node is not in the list we will notify later
     when it connects */
  if (node == NULL) {
    GST_INFO ("Node is not available yet, connecting later.");
  } else {
    if (!gst_inter_pipe_inode_add_listener (node, listener))
      goto add_failed;
    listener_priv->listen_to = g_strdup (node_name);
  }

  if (priv_is_new)
    g_hash_table_insert (listeners, listener, listener_priv);

  /* Only now: this can be the node's last reference, when its owner dropped
   * it while the listener was being attached. The node then leaves the
   * registry from inside this call, and it must find the listener there to
   * detach it. A listener that is registered as attached to a node that no
   * longer exists does not attach to the next node of that name. */
  if (node)
    gst_object_unref (node);

  g_rec_mutex_unlock (&listeners_mutex);

  return TRUE;
already_listen:
  {
    GST_INFO ("Already listening to node %s", node_name);
    g_rec_mutex_unlock (&listeners_mutex);
    return TRUE;
  }
add_failed:
  {
    GST_WARNING ("Could not add listener %s to node %s", listener_name,
        node_name);
    /* We reach here only from the branch that holds a node reference. */
    gst_object_unref (node);
    /* A freshly allocated priv was never inserted into the table, so free it
     * here. An existing priv is owned by the table and left in place. */
    if (priv_is_new)
      gst_inter_pipe_listener_priv_free (listener_priv);
    g_rec_mutex_unlock (&listeners_mutex);
    return FALSE;
  }
}

gboolean
gst_inter_pipe_leave_node (GstInterPipeIListener * listener)
{
  GHashTable *listeners;
  GstInterPipeListenerPriv *listener_priv;

  g_return_val_if_fail (listener != NULL, FALSE);

  g_rec_mutex_lock (&listeners_mutex);

  listeners = gst_inter_pipe_get_listeners ();
  listener_priv = g_hash_table_lookup (listeners, listener);
  if (!listener_priv) {
    GST_INFO ("Listener %p is not registered, nothing to leave", listener);
    g_rec_mutex_unlock (&listeners_mutex);
    return FALSE;
  }

  /* Leaving always takes the listener out of the registry, whatever state
   * its node is in. A listener that stayed behind because its node could not
   * be reached would be notified about every later node, including after the
   * listener itself was freed. */
  gst_inter_pipe_detach_listener (listener_priv);
  g_hash_table_remove (listeners, listener);

  g_rec_mutex_unlock (&listeners_mutex);

  return TRUE;
}

/* Take a strong reference to every registered listener that is still alive.
 * Call with the listeners lock held. */
static GList *
gst_inter_pipe_ref_listeners (void)
{
  GHashTableIter iter;
  gpointer value;
  GList *alive = NULL;

  g_hash_table_iter_init (&iter, gst_inter_pipe_get_listeners ());
  while (g_hash_table_iter_next (&iter, NULL, &value)) {
    GstInterPipeListenerPriv *listener_priv = value;
    gpointer listener = g_weak_ref_get (&listener_priv->ref);

    if (listener)
      alive = g_list_prepend (alive, listener);
  }

  return alive;
}

/* Tell every registered listener about a node. The callbacks join and leave
 * the registry, so they run over a snapshot rather than over the table, and
 * each listener is checked again before it is called: an earlier callback may
 * have taken it out. Call with the listeners lock held, so a listener cannot
 * stop halfway through and be called afterwards.
 *
 * Returns the references that kept the listeners alive. The caller drops
 * them with gst_inter_pipe_unref_listeners after its own unlock, because
 * dropping the last reference destroys a listener. */
static GList *
gst_inter_pipe_notify_listeners (GstInterPipeNotify notify,
    const gchar * node_name)
{
  GHashTable *listeners;
  GList *alive;
  GList *l;

  listeners = gst_inter_pipe_get_listeners ();
  alive = gst_inter_pipe_ref_listeners ();
  for (l = alive; l != NULL; l = l->next) {
    if (g_hash_table_contains (listeners, l->data))
      notify (GST_INTER_PIPE_ILISTENER (l->data), node_name);
  }

  return alive;
}

static void
gst_inter_pipe_unref_listeners (GList * alive)
{
  g_list_free_full (alive, gst_object_unref);
}

gboolean
gst_inter_pipe_add_node (GstInterPipeINode * node, const gchar * node_name)
{
  GHashTable *nodes;
  GstInterPipeNodePriv *node_priv;
  GList *alive;

  g_return_val_if_fail (node != NULL, FALSE);
  g_return_val_if_fail (node_name != NULL, FALSE);

  g_mutex_lock (&nodes_mutex);

  nodes = gst_inter_pipe_get_nodes ();
  if (g_hash_table_contains (nodes, node_name))
    goto no_unique;

  GST_INFO ("Adding node %s", node_name);

  /* Store a GWeakRef rather than a borrowed strong pointer, so a concurrent
   * gst_inter_pipe_get_node can never resurrect this node while it is being
   * finalized. The table still does not keep the node alive.
   *
   * The g_hash_table_contains check above (under the same lock) guarantees a
   * unique key, so the table takes ownership of the entry here. */
  node_priv = g_new0 (GstInterPipeNodePriv, 1);
  node_priv->node = node;
  g_weak_ref_init (&node_priv->ref, node);
  g_hash_table_insert (nodes, g_strdup (node_name), node_priv);

  g_mutex_unlock (&nodes_mutex);

  g_rec_mutex_lock (&listeners_mutex);
  alive = gst_inter_pipe_notify_listeners (gst_inter_pipe_ilistener_node_added,
      node_name);
  g_rec_mutex_unlock (&listeners_mutex);
  gst_inter_pipe_unref_listeners (alive);

  return TRUE;

no_unique:
  {
    GST_WARNING ("Could not add node %s, it is not unique.", node_name);
    g_mutex_unlock (&nodes_mutex);
    return FALSE;
  }
}

gboolean
gst_inter_pipe_remove_node (GstInterPipeINode * node, const gchar * node_name)
{
  GHashTable *nodes;
  GHashTableIter iter;
  gpointer value;
  GstInterPipeNodePriv *node_priv;
  GList *alive;

  g_return_val_if_fail (node != NULL, FALSE);
  g_return_val_if_fail (node_name != NULL, FALSE);

  /* The node leaves the registry and its listeners are detached in one step
   * under the listeners lock. Otherwise a node of the same name could be
   * added and announced in between, to listeners that still count as
   * attached to this one and so would not attach to the new one. */
  g_rec_mutex_lock (&listeners_mutex);
  g_mutex_lock (&nodes_mutex);

  nodes = gst_inter_pipe_get_nodes ();
  GST_INFO ("Removing node %s", node_name);
  node_priv = g_hash_table_lookup (nodes, node_name);
  if (!node_priv) {
    GST_WARNING ("Node %s not found. Could not remove it.", node_name);
    goto not_removed;
  }
  /* A node whose name was already taken never joined the registry. Removing
   * by name alone would take out the node that does own the name, leaving
   * its listeners attached to a node nothing can find again. */
  if (node_priv->node != node) {
    GST_WARNING ("Node %s is registered to another element. Not removing it.",
        node_name);
    goto not_removed;
  }
  g_hash_table_remove (nodes, node_name);
  g_mutex_unlock (&nodes_mutex);

  /* Nothing is attached to a node that has left the registry. Detaching here,
   * rather than leaving it to each listener, keeps the node's own list and
   * the registry in step even for a listener that is being destroyed and can
   * no longer be called. */
  g_hash_table_iter_init (&iter, gst_inter_pipe_get_listeners ());
  while (g_hash_table_iter_next (&iter, NULL, &value)) {
    GstInterPipeListenerPriv *listener_priv = value;

    if (g_strcmp0 (listener_priv->listen_to, node_name))
      continue;

    gst_inter_pipe_inode_remove_listener (node, listener_priv->listener);
    g_free (listener_priv->listen_to);
    listener_priv->listen_to = NULL;
  }

  alive =
      gst_inter_pipe_notify_listeners (gst_inter_pipe_ilistener_node_removed,
      node_name);
  g_rec_mutex_unlock (&listeners_mutex);
  gst_inter_pipe_unref_listeners (alive);

  return TRUE;

not_removed:
  {
    g_mutex_unlock (&nodes_mutex);
    g_rec_mutex_unlock (&listeners_mutex);
    return FALSE;
  }
}
