/* GStreamer
 * Copyright (C) 2026 Brian Hawkins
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

#include <gst/check/gstcheck.h>

/*
 * The listener registry must hold a listener exactly as long as that listener
 * is started. A stopped listener that stays registered is told about every
 * node that comes and goes afterwards; once it has been freed that
 * notification runs on freed memory.
 *
 * The tests observe the registry through a node's num-listeners property: a
 * listener that is still registered re-attaches when a node with the name it
 * listens to appears, so a stopped listener shows up as a listener the new
 * node should not have.
 */

#define NODE_PIPELINE "appsrc ! interpipesink name=node async=false"

static GstElement *
launch (const gchar * description)
{
  GError *error = NULL;
  GstElement *pipeline;

  pipeline = gst_parse_launch (description, &error);
  fail_if (error != NULL, "Could not build '%s': %s", description,
      error ? error->message : "");
  fail_if (pipeline == NULL);

  return pipeline;
}

static void
play (GstElement * pipeline)
{
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (pipeline, GST_STATE_PLAYING));
}

static void
stop (GstElement * pipeline)
{
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (pipeline, GST_STATE_NULL));
}

static guint
num_listeners (GstElement * node_pipeline)
{
  GstElement *node;
  guint listeners = G_MAXUINT;

  node = gst_bin_get_by_name (GST_BIN (node_pipeline), "node");
  fail_if (node == NULL);
  g_object_get (node, "num-listeners", &listeners, NULL);
  gst_object_unref (node);

  return listeners;
}

/*
 * The ordinary order: the node goes away, then the listener stops, then a
 * node with the same name comes back. The stopped listener must not attach.
 */
GST_START_TEST (stopped_listener_ignores_new_node)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;

  node_pipeline = launch (NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc listen-to=node ! "
      "fakesink async=false");

  play (node_pipeline);
  play (listener_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  stop (listener_pipeline);

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  gst_object_unref (listener_pipeline);
}

GST_END_TEST;

static void
stop_pipeline_cb (gpointer pipeline, GObject * disposed_node)
{
  gst_element_set_state (GST_ELEMENT (pipeline), GST_STATE_NULL);
}

/*
 * The listener stops while its node is being destroyed: the node can no
 * longer be looked up, but it has not left the registry yet. Two pipelines
 * torn down on different threads meet in this window; the weak notify puts
 * the listener's stop inside it deterministically.
 */
GST_START_TEST (listener_stopped_while_node_is_destroyed)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;
  GstElement *node;

  node_pipeline = launch (NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc listen-to=node ! "
      "fakesink async=false");

  play (node_pipeline);
  play (listener_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  node = gst_bin_get_by_name (GST_BIN (node_pipeline), "node");
  g_object_weak_ref (G_OBJECT (node), stop_pipeline_cb, listener_pipeline);
  gst_object_unref (node);

  stop (node_pipeline);
  gst_object_unref (node_pipeline);

  /* The weak notify ran: the listener pipeline is stopped. */
  fail_unless_equals_int (GST_STATE_NULL, GST_STATE (listener_pipeline));

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  gst_object_unref (listener_pipeline);
}

GST_END_TEST;

static void
destroy_pipeline_cb (gpointer pipeline, GObject * disposed_node)
{
  gst_element_set_state (GST_ELEMENT (pipeline), GST_STATE_NULL);
  gst_object_unref (pipeline);
}

/*
 * The same window, and the listener is freed in it as well. The node's own
 * removal is the first notification sent afterwards; it must not reach the
 * freed listener.
 */
GST_START_TEST (listener_destroyed_while_node_is_destroyed)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;
  GstElement *node;

  node_pipeline = launch (NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc listen-to=node ! "
      "fakesink async=false");

  play (node_pipeline);
  play (listener_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  node = gst_bin_get_by_name (GST_BIN (node_pipeline), "node");
  g_object_weak_ref (G_OBJECT (node), destroy_pipeline_cb, listener_pipeline);
  gst_object_unref (node);

  stop (node_pipeline);
  gst_object_unref (node_pipeline);

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

static GstElement *dropped_during_attach = NULL;
static gint attach_queries = 0;

static GstPadProbeReturn
drop_node_on_caps_query (GstPad * pad, GstPadProbeInfo * info, gpointer data)
{
  GstQuery *query = GST_PAD_PROBE_INFO_QUERY (info);

  if (GST_QUERY_TYPE (query) == GST_QUERY_CAPS && dropped_during_attach) {
    GstElement *node_pipeline = dropped_during_attach;

    dropped_during_attach = NULL;
    attach_queries++;
    /* Never started, so it can be dropped as it is. */
    gst_object_unref (node_pipeline);
  }

  return GST_PAD_PROBE_OK;
}

/*
 * The node's owner drops it while a listener is being attached to it for the
 * first time. Attaching asks the listener for its caps, and the probe drops
 * the node from inside that query. The listener is left running with no
 * node, so the next node of that name must get it.
 */
GST_START_TEST (node_dropped_while_listener_attaches)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;
  GstElement *listener;
  GstPad *pad;

  node_pipeline = launch (NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");

  listener = gst_bin_get_by_name (GST_BIN (listener_pipeline), "tap");
  pad = gst_element_get_static_pad (listener, "src");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_QUERY_DOWNSTREAM,
      drop_node_on_caps_query, NULL, NULL);
  gst_object_unref (pad);
  gst_object_unref (listener);

  dropped_during_attach = node_pipeline;
  attach_queries = 0;
  play (listener_pipeline);
  fail_unless_equals_int (1, attach_queries);

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  stop (listener_pipeline);
  gst_object_unref (listener_pipeline);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

static gint keep_switching;

static gpointer
switch_listen_to (gpointer listener)
{
  guint i = 0;

  while (g_atomic_int_get (&keep_switching)) {
    g_object_set (listener, "listen-to", (i++ % 2) ? "node" : "other", NULL);
    g_thread_yield ();
  }

  return NULL;
}

/*
 * listen-to is set on one thread while the listener starts and stops on
 * another. However the two interleave, a listener that has stopped is not
 * attached: one that was would be destroyed while its node still pushed
 * to it. The interleaving that attaches a stopped listener is a few
 * instructions wide, so this is a guard on the locking, which must neither
 * deadlock nor leave a listener behind; it does not reproduce the race on
 * demand.
 */
GST_START_TEST (listen_to_set_while_listener_stops)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;
  GstElement *listener;
  GThread *thread;
  gint i;

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);

  listener_pipeline = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");
  listener = gst_bin_get_by_name (GST_BIN (listener_pipeline), "tap");

  g_atomic_int_set (&keep_switching, 1);
  thread = g_thread_new ("switch-listen-to", switch_listen_to, listener);

  for (i = 0; i < 300; i++) {
    play (listener_pipeline);
    stop (listener_pipeline);
  }

  g_atomic_int_set (&keep_switching, 0);
  g_thread_join (thread);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  gst_object_unref (listener);
  gst_object_unref (listener_pipeline);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

/*
 * A bare element, outside any pipeline, registers when it starts and leaves
 * when it stops, the same as one inside a pipeline.
 */
GST_START_TEST (bare_listener_leaves_registry)
{
  GstElement *node_pipeline;
  GstElement *listener;

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);

  listener = gst_element_factory_make ("interpipesrc", NULL);
  fail_if (listener == NULL);
  g_object_set (listener, "listen-to", "node", NULL);
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (listener, GST_STATE_PAUSED));
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  stop (listener);
  gst_object_unref (listener);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);

  /* Nothing is left to notify. */
  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

/*
 * Two listeners with the same element name, in different pipelines, are two
 * listeners. Element names are only unique inside one bin.
 */
GST_START_TEST (same_named_listeners_are_independent)
{
  GstElement *node_pipeline;
  GstElement *first;
  GstElement *second;

  node_pipeline = launch (NODE_PIPELINE);
  first = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");
  second = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");

  play (node_pipeline);
  play (first);
  play (second);
  fail_unless_equals_int (2, num_listeners (node_pipeline));

  /* Stopping one leaves the other attached. */
  stop (first);
  gst_object_unref (first);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  /* The survivor still follows its node across a rebuild. */
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  stop (second);
  gst_object_unref (second);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

/*
 * An element that asks for a node name already in use never becomes a node.
 * When it goes away it must not take the real node out of the registry.
 */
GST_START_TEST (duplicate_node_does_not_remove_original)
{
  GstElement *node_pipeline;
  GstElement *duplicate;
  GstElement *first;
  GstElement *second;

  node_pipeline = launch (NODE_PIPELINE);
  first = launch ("interpipesrc listen-to=node ! fakesink async=false");
  play (node_pipeline);
  play (first);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  duplicate = launch (NODE_PIPELINE);
  play (duplicate);
  fail_unless_equals_int (0, num_listeners (duplicate));
  stop (duplicate);
  gst_object_unref (duplicate);

  /* The original is untouched and can still be found by a new listener. */
  fail_unless_equals_int (1, num_listeners (node_pipeline));
  second = launch ("interpipesrc listen-to=node ! fakesink async=false");
  play (second);
  fail_unless_equals_int (2, num_listeners (node_pipeline));

  stop (first);
  stop (second);
  fail_unless_equals_int (0, num_listeners (node_pipeline));
  gst_object_unref (first);
  gst_object_unref (second);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

/*
 * A running listener follows its node across any number of rebuilds, and
 * leaves for good once it stops.
 */
GST_START_TEST (listener_follows_rebuilt_node)
{
  GstElement *node_pipeline;
  GstElement *listener_pipeline;
  gint i;

  listener_pipeline = launch ("interpipesrc listen-to=node ! "
      "fakesink async=false");
  play (listener_pipeline);

  for (i = 0; i < 5; i++) {
    node_pipeline = launch (NODE_PIPELINE);
    play (node_pipeline);
    fail_unless_equals_int (1, num_listeners (node_pipeline));
    stop (node_pipeline);
    gst_object_unref (node_pipeline);
  }

  stop (listener_pipeline);
  gst_object_unref (listener_pipeline);

  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
}

GST_END_TEST;

#define OTHER_NODE_PIPELINE "appsrc ! interpipesink name=other async=false"

static guint
num_listeners_of (GstElement * node_pipeline, const gchar * node_name)
{
  GstElement *node;
  guint listeners = G_MAXUINT;

  node = gst_bin_get_by_name (GST_BIN (node_pipeline), node_name);
  fail_if (node == NULL);
  g_object_get (node, "num-listeners", &listeners, NULL);
  gst_object_unref (node);

  return listeners;
}

static gchar *
listening_to (GstElement * listener)
{
  gchar *node_name = NULL;

  g_object_get (listener, "listen-to", &node_name, NULL);

  return node_name;
}

/*
 * Something to do from inside an attach. A node asks a listener for its caps
 * while it attaches it, which queries the listener's peer, and a probe on
 * that query runs on the stack that is attaching. The action runs once, for
 * the first caps query made on the thread that armed it.
 */
typedef void (*AttachAction) (gpointer data);

static AttachAction attach_action = NULL;
static gpointer attach_action_data = NULL;
static GThread *attach_thread = NULL;
static gint attach_actions = 0;

static GstPadProbeReturn
act_on_caps_query (GstPad * pad, GstPadProbeInfo * info, gpointer data)
{
  GstQuery *query = GST_PAD_PROBE_INFO_QUERY (info);

  if (GST_QUERY_TYPE (query) == GST_QUERY_CAPS && attach_action
      && attach_thread == g_thread_self ()) {
    AttachAction action = attach_action;

    attach_action = NULL;
    attach_actions++;
    action (attach_action_data);
  }

  return GST_PAD_PROBE_OK;
}

static GstElement *
tap_with_attach_probe (GstElement * listener_pipeline)
{
  GstElement *listener;
  GstPad *pad;

  listener = gst_bin_get_by_name (GST_BIN (listener_pipeline), "tap");
  fail_if (listener == NULL);
  pad = gst_element_get_static_pad (listener, "src");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_QUERY_DOWNSTREAM,
      act_on_caps_query, NULL, NULL);
  gst_object_unref (pad);

  return listener;
}

static void
during_next_attach (AttachAction action, gpointer data)
{
  attach_action_data = data;
  attach_thread = g_thread_self ();
  attach_actions = 0;
  attach_action = action;
}

static void
listen_to_other_cb (gpointer data)
{
  g_object_set (data, "listen-to", "other", NULL);
}

static void
listen_to_nothing_cb (gpointer data)
{
  g_object_set (data, "listen-to", NULL, NULL);
}

static void
stop_cb (gpointer data)
{
  gst_element_set_state (GST_ELEMENT (data), GST_STATE_NULL);
}

/*
 * listen-to is set from inside the attach that a start makes. The start and
 * the set are on one stack, so they cannot wait for each other. The set is
 * the later request: the listener ends up on its node and nowhere else.
 */
GST_START_TEST (listen_to_set_while_start_attaches)
{
  GstElement *node_pipeline;
  GstElement *other_pipeline;
  GstElement *listener_pipeline;
  GstElement *listener;
  gchar *node_name;

  node_pipeline = launch (NODE_PIPELINE);
  other_pipeline = launch (OTHER_NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");
  listener = tap_with_attach_probe (listener_pipeline);

  play (node_pipeline);
  play (other_pipeline);

  during_next_attach (listen_to_other_cb, listener);
  play (listener_pipeline);
  fail_unless_equals_int (1, attach_actions);

  fail_unless_equals_int (0, num_listeners (node_pipeline));
  fail_unless_equals_int (1, num_listeners_of (other_pipeline, "other"));
  node_name = listening_to (listener);
  fail_unless_equals_string ("other", node_name);
  g_free (node_name);

  stop (listener_pipeline);
  fail_unless_equals_int (0, num_listeners_of (other_pipeline, "other"));

  gst_object_unref (listener);
  gst_object_unref (listener_pipeline);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  stop (other_pipeline);
  gst_object_unref (other_pipeline);
}

GST_END_TEST;

/*
 * A listener that is already registered is moved to another node, and it is
 * stopped from inside that attach. The stop takes its entry out of the
 * registry while the move is still using it. The listener ends up stopped
 * and on no node, and keeps the name it was given for its next start.
 */
GST_START_TEST (listener_stopped_while_listen_to_attaches)
{
  GstElement *node_pipeline;
  GstElement *other_pipeline;
  GstElement *listener_pipeline;
  GstElement *listener;
  gchar *node_name;

  node_pipeline = launch (NODE_PIPELINE);
  other_pipeline = launch (OTHER_NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");
  listener = tap_with_attach_probe (listener_pipeline);

  play (node_pipeline);
  play (other_pipeline);
  play (listener_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  during_next_attach (stop_cb, listener_pipeline);
  g_object_set (listener, "listen-to", "other", NULL);
  fail_unless_equals_int (1, attach_actions);

  fail_unless_equals_int (0, num_listeners (node_pipeline));
  fail_unless_equals_int (0, num_listeners_of (other_pipeline, "other"));
  node_name = listening_to (listener);
  fail_unless_equals_string ("other", node_name);
  g_free (node_name);

  /* Stopped and out of the registry: a new node does not get it. */
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  node_pipeline = launch (NODE_PIPELINE);
  play (node_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));

  /* The next start attaches it to the node it was last given. */
  play (listener_pipeline);
  fail_unless_equals_int (0, num_listeners (node_pipeline));
  fail_unless_equals_int (1, num_listeners_of (other_pipeline, "other"));

  stop (listener_pipeline);
  gst_object_unref (listener);
  gst_object_unref (listener_pipeline);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  stop (other_pipeline);
  gst_object_unref (other_pipeline);
}

GST_END_TEST;

/*
 * A listener that is already registered is moved to another node, and
 * listen-to is cleared from inside that attach. Clearing it leaves the
 * registry, which frees the entry the move is using. The clear is the later
 * request: the listener is running, on no node, and listens to nothing.
 */
GST_START_TEST (listen_to_cleared_while_listen_to_attaches)
{
  GstElement *node_pipeline;
  GstElement *other_pipeline;
  GstElement *listener_pipeline;
  GstElement *listener;
  gchar *node_name;

  node_pipeline = launch (NODE_PIPELINE);
  other_pipeline = launch (OTHER_NODE_PIPELINE);
  listener_pipeline = launch ("interpipesrc name=tap listen-to=node ! "
      "fakesink async=false");
  listener = tap_with_attach_probe (listener_pipeline);

  play (node_pipeline);
  play (other_pipeline);
  play (listener_pipeline);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  during_next_attach (listen_to_nothing_cb, listener);
  g_object_set (listener, "listen-to", "other", NULL);
  fail_unless_equals_int (1, attach_actions);

  fail_unless_equals_int (0, num_listeners (node_pipeline));
  fail_unless_equals_int (0, num_listeners_of (other_pipeline, "other"));
  node_name = listening_to (listener);
  fail_unless (node_name == NULL);

  /* Out of the registry: a node of either name does not get it. */
  stop (other_pipeline);
  gst_object_unref (other_pipeline);
  other_pipeline = launch (OTHER_NODE_PIPELINE);
  play (other_pipeline);
  fail_unless_equals_int (0, num_listeners_of (other_pipeline, "other"));

  /* Still running, and still able to listen. */
  g_object_set (listener, "listen-to", "node", NULL);
  fail_unless_equals_int (1, num_listeners (node_pipeline));

  stop (listener_pipeline);
  gst_object_unref (listener);
  gst_object_unref (listener_pipeline);
  stop (node_pipeline);
  gst_object_unref (node_pipeline);
  stop (other_pipeline);
  gst_object_unref (other_pipeline);
}

GST_END_TEST;

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("listener_registry");

  suite_add_tcase (suite, tc);
  tcase_add_test (tc, stopped_listener_ignores_new_node);
  tcase_add_test (tc, listener_stopped_while_node_is_destroyed);
  tcase_add_test (tc, listener_destroyed_while_node_is_destroyed);
  tcase_add_test (tc, node_dropped_while_listener_attaches);
  tcase_add_test (tc, listen_to_set_while_listener_stops);
  tcase_add_test (tc, bare_listener_leaves_registry);
  tcase_add_test (tc, same_named_listeners_are_independent);
  tcase_add_test (tc, duplicate_node_does_not_remove_original);
  tcase_add_test (tc, listener_follows_rebuilt_node);
  tcase_add_test (tc, listen_to_set_while_start_attaches);
  tcase_add_test (tc, listener_stopped_while_listen_to_attaches);
  tcase_add_test (tc, listen_to_cleared_while_listen_to_attaches);

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
