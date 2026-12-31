/* GStreamer
 * Copyright (C) 2013-2016 Michael Grüner <michael.gruner@ridgerun.com>
 * Copyright (C) 2014 Jose Jimenez <jose.jimenez@ridgerun.com>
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
/**
 * SECTION:gstinterpipesrc
 * @see_also: #GstInterPipeSink
 *
 * Source element for interpipeline communication
 *
 * <refsect2>
 * <title>Example launch line</title>
 * |[
 * gst-launch \
 *   videotestsrc ! interpipesink name=test \
 *   interpipesrc listen-to=test ! xvimagesink
 * ]| Send buffers across two different pipelines
 * </refsect2>
 */

#ifdef HAVE_CONFIG_H
#  include "config.h"
#endif

#include <gst/gst.h>
#include <gst/base/gstbasesink.h>
#include "gstinterpipe.h"
#include "gstinterpipesrc.h"
#include "gstinterpipeilistener.h"

GST_DEBUG_CATEGORY_STATIC (gst_inter_pipe_src_debug);
#define GST_CAT_DEFAULT gst_inter_pipe_src_debug

#define GST_INTER_PIPE_SRC_PAD(obj)  (GST_BASE_SRC_CAST (obj)->srcpad)

enum
{
  PROP_0,
  /* Offset own property ids well above the inherited GstAppSrc range so they
   * never collide with parent property ids (is-live, format, block, ...).
   * Inherited properties fall through to the chained-up default case. */
  PROP_LISTEN_TO = 0x100,
  PROP_BLOCK_SWITCH,
  PROP_ALLOW_RENEGOTIATION,
  PROP_STREAM_SYNC,
  PROP_ACCEPT_EVENTS,
  PROP_ACCEPT_EOS_EVENT
};

static void gst_inter_pipe_src_set_property (GObject * object, guint prop_id,
    const GValue * value, GParamSpec * pspec);
static void gst_inter_pipe_src_get_property (GObject * object, guint prop_id,
    GValue * value, GParamSpec * pspec);
static void gst_inter_pipe_src_finalize (GObject * object);
static GstFlowReturn gst_inter_pipe_src_create (GstBaseSrc * base,
    guint64 offset, guint size, GstBuffer ** buf);


static const gchar *gst_inter_pipe_src_get_name (GstInterPipeIListener *
    listener);
static GstCaps *gst_inter_pipe_src_get_caps (GstInterPipeIListener * listener,
    gboolean * negotiated);
static gboolean gst_inter_pipe_src_is_negotiated (GstInterPipeIListener *
    listener);
static gboolean gst_inter_pipe_src_set_caps (GstInterPipeIListener * listener,
    const GstCaps * caps);
static gboolean gst_inter_pipe_src_node_added (GstInterPipeIListener * listener,
    const gchar * node_name);
static gboolean gst_inter_pipe_src_node_removed (GstInterPipeIListener *
    listener, const gchar * node_name);
static gboolean gst_inter_pipe_src_push_buffer (GstInterPipeIListener * iface,
    GstBuffer * buffer, guint64 basetime);
static gboolean gst_inter_pipe_src_push_event (GstInterPipeIListener * iface,
    GstEvent * event, guint64 basetime);
static gboolean gst_inter_pipe_src_send_eos (GstInterPipeIListener * iface);
static gboolean gst_inter_pipe_src_push_query (GstInterPipeIListener * iface,
    GstQuery * query);
static gboolean gst_inter_pipe_src_listen_node (GstInterPipeSrc * src,
    const gchar * node_name);
static gboolean gst_inter_pipe_src_start (GstBaseSrc * base);
static gboolean gst_inter_pipe_src_stop (GstBaseSrc * base);
static gboolean gst_inter_pipe_src_negotiate (GstBaseSrc * base);
static gboolean gst_inter_pipe_src_event (GstBaseSrc * base, GstEvent * event);
static gboolean gst_inter_pipe_src_send_event (GstElement * element,
    GstEvent * event);
static gboolean gst_inter_pipe_src_query (GstBaseSrc * base, GstQuery * query);
static GstClockTime gst_inter_pipe_src_node_latency (GstInterPipeSrc * src);
static void gst_inter_pipe_src_request_latency_recalculation (GstInterPipeSrc *
    src);
static GstEvent *gst_inter_pipe_src_own_segment (GstInterPipeSrc * src,
    GstEvent * producer);
static void gst_inter_pipe_src_latency_changed (GstInterPipeIListener * iface);
static void gst_inter_pipe_ilistener_init (GstInterPipeIListenerInterface *
    iface);


typedef enum
{
  GST_INTER_PIPE_SRC_RESTART_TIMESTAMP,
  GST_INTER_PIPE_SRC_PASSTHROUGH_TIMESTAMP,
  GST_INTER_PIPE_SRC_COMPENSATE_TIMESTAMP
} GstInterPipeSrcStreamSync;


#define GST_TYPE_INTER_PIPE_SRC_STREAM_SYNC (gst_inter_pipe_src_stream_sync_get_type ())
static GType
gst_inter_pipe_src_stream_sync_get_type (void)
{
  static GType inter_pipe_src_stream_sync_type = 0;
  static const GEnumValue stream_sync_types[] = {
    {GST_INTER_PIPE_SRC_RESTART_TIMESTAMP, "Restart Timestamp", "restart-ts"},
    {GST_INTER_PIPE_SRC_PASSTHROUGH_TIMESTAMP, "Passthrough Timestamp",
        "passthrough-ts"},
    {GST_INTER_PIPE_SRC_COMPENSATE_TIMESTAMP, "Compensate Timestamp",
        "compensate-ts"},
    {0, NULL, NULL}
  };
  if (!inter_pipe_src_stream_sync_type) {
    inter_pipe_src_stream_sync_type =
        g_enum_register_static ("GstInterPipeSrcStreamSync", stream_sync_types);
  }
  return inter_pipe_src_stream_sync_type;
}

/* A serial event from the node, and how many buffers this element had queued
 * when it arrived: it is due once that many buffers have been taken. */
typedef struct
{
  GstEvent *event;
  guint64 after;
} GstInterPipeSrcSerialEvent;

/* What a buffer in the appsrc queue is known by. Not its address: appsrc
 * hands out a copy of a buffer it has to mark as a discontinuity, which it
 * does after dropping one, or to timestamp. The copy shares the memory. No
 * reference is kept, the memory is only compared. */
typedef struct
{
  gconstpointer memory;
  GstClockTime pts;
  GstClockTime dts;
} GstInterPipeSrcBufferId;

struct _GstInterPipeSrc
{
  GstAppSrc parent;

  /* Name of the node to listen to */
  gchar *listen_to;

  /* Currently started and listening */
  gboolean listening;

  /* Whether the element is between start() and stop(), and the lock that
   * makes start, stop and a change of listen-to take turns. Without it a
   * listen-to set on one thread while the element stops on another can
   * register the element after its stop has left, and a stopped element
   * that is still attached to a node is destroyed under that node's
   * streaming thread. Taken before the registry's lock, so never from the
   * node-added and node-removed callbacks, which run under that one.
   *
   * The lock is held across the registry call, and that call runs code the
   * element does not control: attaching queries the peer for its caps, and
   * dropping a node can destroy it. Either may come back into a stop or a
   * change of listen-to on the same stack, so the lock is recursive. Such a
   * nested change is complete when it returns, and it is the later one:
   * listen_changes counts every change, and one that finds the count moved
   * across its own registry call leaves the element as the nested change
   * left it. Protected by listen_lock. */
  gboolean started;
  GRecMutex listen_lock;
  guint listen_changes;

  /* Pending serial events, each a GstInterPipeSrcSerialEvent, guarded by
   * serial_events_lock because they are queued from the node's streaming
   * thread and drained from this element's. An event must reach downstream
   * after the buffers the node forwarded before it and before the ones it
   * forwarded after it. Buffers wait in the appsrc queue, so each has a
   * place in a sequence, and an event is queued with the place of the buffer
   * it follows.
   *
   * buffers_queued is the place of the last buffer this element put in the
   * appsrc queue. The thread that pushes them counts it up, once a push has
   * returned. Only a queue with leaky-type=upstream has create() correct it:
   * that queue reports a push as successful when it refused the buffer, so
   * the count is brought to what the queue did accept. buffers_taken is the
   * place of the last buffer create() took out, worked out by
   * gst_inter_pipe_src_place_taken_buffer.
   *
   * create() can have a buffer before the push that queued it has returned.
   * pushing is set while a push is under way and not counted, with what its
   * buffer is known by in pushing_id. pushing_repeated says that the buffer
   * of the push before it, in queued_id, has the same memory, so that taking
   * one cannot be told from taking the other for certain. flushes counts the
   * flushes sent to the element, for a push to know that one went by. */
  GQueue *pending_serial_events;
  guint64 buffers_queued;
  guint64 buffers_taken;
  gboolean pushing;
  gboolean pushing_repeated;
  GstInterPipeSrcBufferId pushing_id;
  GstInterPipeSrcBufferId queued_id;
  guint flushes;
  GMutex serial_events_lock;

  /* Block switch */
  gboolean block_switch;

  /* Flag that allows initial negotiation */
  gboolean first_switch;

  /* Whether caps have been set for the current attachment. Reset on every
   * (re)attach so a node switch re-primes caps from the new node's first
   * buffer. Backs gst_inter_pipe_src_is_negotiated. */
  gboolean caps_primed;

  /* Allow caps renegotiation */
  gboolean allow_renegotiation;

  /* Stream synchronization */
  GstInterPipeSrcStreamSync stream_sync;

  /* Producer render delay this element last asked its pipeline to apply,
   * cached so create() can tell when it changed. Only create() compares and
   * stores it, under the object lock; the latency query just reads the node
   * (see gst_inter_pipe_src_query). */
  GstClockTime producer_latency;

  /* Set (atomically) when the producer's render delay may have changed: on
   * every attach to a node and when the node reports a new latency. create()
   * clears it and re-reads the delay, so the node lookup runs on this
   * element's streaming thread and only when needed, not per buffer. */
  gint latency_check;

  /* Accept events from the node being listened to */
  gboolean accept_events;

  /* Accept end of stream event */
  gboolean accept_eos_event;
};

struct _GstInterPipeSrcClass
{
  GstAppSrcClass parent_class;
};

G_DEFINE_TYPE_WITH_CODE (GstInterPipeSrc, gst_inter_pipe_src, GST_TYPE_APP_SRC,
    G_IMPLEMENT_INTERFACE (GST_INTER_PIPE_TYPE_ILISTENER,
        gst_inter_pipe_ilistener_init));

static void
gst_inter_pipe_src_class_init (GstInterPipeSrcClass * klass)
{
  GObjectClass *gobject_class;
  GstElementClass *element_class;
  GstBaseSrcClass *basesrc_class;

  gobject_class = G_OBJECT_CLASS (klass);
  element_class = GST_ELEMENT_CLASS (klass);
  basesrc_class = GST_BASE_SRC_CLASS (klass);

  GST_DEBUG_CATEGORY_INIT (gst_inter_pipe_src_debug, "interpipesrc",
      0, "interpipeline source");

  gst_element_class_set_static_metadata (element_class,
      "Inter pipeline source",
      "Generic/Source",
      "Source for internal pipeline buffers communication",
      "Michael Grüner <michael.gruner@ridgerun.com>");

  gobject_class->set_property = gst_inter_pipe_src_set_property;
  gobject_class->get_property = gst_inter_pipe_src_get_property;
  gobject_class->finalize = gst_inter_pipe_src_finalize;

  g_object_class_install_property (gobject_class, PROP_LISTEN_TO,
      g_param_spec_string ("listen-to", "Listen To",
          "The name of the node to listen to.",
          NULL, G_PARAM_READWRITE | G_PARAM_STATIC_STRINGS));

  g_object_class_install_property (gobject_class, PROP_BLOCK_SWITCH,
      g_param_spec_boolean ("block-switch", "Block Switch",
          "Disable the ability to swich between nodes.",
          FALSE, G_PARAM_WRITABLE | G_PARAM_STATIC_STRINGS));

  g_object_class_install_property (gobject_class, PROP_ALLOW_RENEGOTIATION,
      g_param_spec_boolean ("allow-renegotiation", "Allow Renegotiation",
          "Allow caps renegotiation when switching to a node with different caps",
          TRUE, G_PARAM_WRITABLE | G_PARAM_STATIC_STRINGS));

  g_object_class_install_property (gobject_class, PROP_STREAM_SYNC,
      g_param_spec_enum ("stream-sync", "Stream Synchronization",
          "Define buffer synchronization between the different pipelines. "
          "With passthrough-ts and compensate-ts the producer's render latency "
          "is reported through this element's latency query, which the "
          "downstream pipeline only applies when is-live is true",
          GST_TYPE_INTER_PIPE_SRC_STREAM_SYNC,
          GST_INTER_PIPE_SRC_PASSTHROUGH_TIMESTAMP,
          G_PARAM_WRITABLE | G_PARAM_STATIC_STRINGS));

  g_object_class_install_property (gobject_class, PROP_ACCEPT_EVENTS,
      g_param_spec_boolean ("accept-events", "Accept Events",
          "Accept events from the node being listened to",
          TRUE, G_PARAM_WRITABLE | G_PARAM_STATIC_STRINGS));

  g_object_class_install_property (gobject_class, PROP_ACCEPT_EOS_EVENT,
      g_param_spec_boolean ("accept-eos-event", "Accept EOS Events",
          "Accept end-of-stream events from the node being listened to",
          TRUE, G_PARAM_WRITABLE | G_PARAM_STATIC_STRINGS));

  element_class->send_event = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_send_event);

  basesrc_class->start = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_start);
  basesrc_class->stop = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_stop);
  basesrc_class->negotiate = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_negotiate);
  basesrc_class->event = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_event);
  basesrc_class->create = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_create);
  basesrc_class->query = GST_DEBUG_FUNCPTR (gst_inter_pipe_src_query);
}

static void
gst_inter_pipe_src_identify_buffer (GstBuffer * buffer,
    GstInterPipeSrcBufferId * id)
{
  id->memory = NULL;
  id->pts = GST_CLOCK_TIME_NONE;
  id->dts = GST_CLOCK_TIME_NONE;

  if (buffer == NULL)
    return;

  if (gst_buffer_n_memory (buffer) > 0)
    id->memory = gst_buffer_peek_memory (buffer, 0);
  id->pts = GST_BUFFER_PTS (buffer);
  id->dts = GST_BUFFER_DTS (buffer);
}

static void
gst_inter_pipe_src_init (GstInterPipeSrc * src)
{
  gst_app_src_set_emit_signals (GST_APP_SRC (src), FALSE);

  src->listen_to = NULL;
  src->listening = FALSE;
  src->started = FALSE;
  src->listen_changes = 0;
  g_rec_mutex_init (&src->listen_lock);
  src->pending_serial_events = g_queue_new ();
  src->buffers_queued = 0;
  src->buffers_taken = 0;
  src->pushing = FALSE;
  src->pushing_repeated = FALSE;
  gst_inter_pipe_src_identify_buffer (NULL, &src->pushing_id);
  gst_inter_pipe_src_identify_buffer (NULL, &src->queued_id);
  src->flushes = 0;
  g_mutex_init (&src->serial_events_lock);
  src->block_switch = FALSE;
  src->allow_renegotiation = TRUE;
  src->first_switch = TRUE;
  src->caps_primed = FALSE;
  src->stream_sync = GST_INTER_PIPE_SRC_PASSTHROUGH_TIMESTAMP;
  src->producer_latency = 0;
  src->latency_check = 0;
  src->accept_events = TRUE;
  src->accept_eos_event = TRUE;
}

static void
gst_inter_pipe_src_set_property (GObject * object, guint prop_id,
    const GValue * value, GParamSpec * pspec)
{
  GstInterPipeSrc *src;
  GstInterPipeIListener *listener;
  gchar *node_name;

  g_return_if_fail (GST_IS_INTER_PIPE_SRC (object));

  src = GST_INTER_PIPE_SRC (object);
  listener = GST_INTER_PIPE_ILISTENER (src);

  switch (prop_id) {
    case PROP_LISTEN_TO:{
      /* listen_to is read on the streaming thread (e.g. gst_inter_pipe_src_event,
       * the node-notify callbacks); guard every read/write with the object lock,
       * but never hold it across a listen/leave call (those take the global
       * registry lock and the object lock is non-recursive). */
      gchar *old_name;
      gchar *before;
      gboolean replaced;
      guint change;

      node_name = g_strdup (g_value_get_string (value));

      g_rec_mutex_lock (&src->listen_lock);
      change = ++src->listen_changes;
      GST_OBJECT_LOCK (src);
      before = g_strdup (src->listen_to);
      GST_OBJECT_UNLOCK (src);

      if (g_strcmp0 (before, node_name) == 0) {
        /* We are already listening to that node, so nothing to do */
        GST_INFO_OBJECT (src, "Already listening to node %s", node_name);
        g_free (node_name);
      } else if (node_name != NULL) {
        gboolean listening = FALSE;

        if (src->started) {
          /* valid node_name, BaseSrc started */
          listening = gst_inter_pipe_src_listen_node (src, node_name);
        }

        /* The attach runs code that can stop the element or set another
         * listen-to on this stack. Either is the later change and is
         * finished. Another listen-to has replaced this one altogether. A
         * stop has not: the name still has to be kept for the next start. */
        GST_OBJECT_LOCK (src);
        replaced = change != src->listen_changes
            && g_strcmp0 (src->listen_to, before) != 0;
        if (replaced || (src->started && !listening)) {
          GST_OBJECT_UNLOCK (src);
          if (replaced)
            GST_INFO_OBJECT (src, "Listening to node %s was replaced by a "
                "listen-to set while attaching", node_name);
          else if (change == src->listen_changes)
            GST_ERROR_OBJECT (src, "Could not listen to node %s", node_name);
          g_free (node_name);
        } else {
          old_name = src->listen_to;
          src->listen_to = node_name;
          src->listening = src->started && listening;
          GST_OBJECT_UNLOCK (src);
          g_free (old_name);
          if (listening)
            GST_INFO_OBJECT (src, "Listening to node %s", node_name);
        }
      } else {
        /* NULL node name. Leaving can destroy the node, and what runs then
         * can set another listen-to, which is the later change and stands. */
        if (src->listening && !gst_inter_pipe_leave_node (listener))
          GST_WARNING_OBJECT (src, "Unable to remove listener from node");

        GST_OBJECT_LOCK (src);
        replaced = change != src->listen_changes
            && g_strcmp0 (src->listen_to, before) != 0;
        if (replaced) {
          GST_OBJECT_UNLOCK (src);
        } else {
          old_name = src->listen_to;
          src->listen_to = NULL;
          src->listening = FALSE;
          GST_OBJECT_UNLOCK (src);
          g_free (old_name);
        }
      }
      g_free (before);
      g_rec_mutex_unlock (&src->listen_lock);
      break;
    }
    case PROP_BLOCK_SWITCH:
      src->block_switch = g_value_get_boolean (value);
      break;
    case PROP_ALLOW_RENEGOTIATION:
      src->allow_renegotiation = g_value_get_boolean (value);
      break;
    case PROP_STREAM_SYNC:
      src->stream_sync = g_value_get_enum (value);
      break;
    case PROP_ACCEPT_EVENTS:
      src->accept_events = g_value_get_boolean (value);
      break;
    case PROP_ACCEPT_EOS_EVENT:
      src->accept_eos_event = g_value_get_boolean (value);
      break;
    default:
      /* Chain inherited GstAppSrc properties (is-live, format, block, ...)
       * up to the parent so they are actually applied. */
      G_OBJECT_CLASS (gst_inter_pipe_src_parent_class)->set_property (object,
          prop_id, value, pspec);
      break;
  }
}

static void
gst_inter_pipe_src_get_property (GObject * object, guint prop_id,
    GValue * value, GParamSpec * pspec)
{
  GstInterPipeSrc *src;

  g_return_if_fail (GST_IS_INTER_PIPE_SRC (object));

  src = GST_INTER_PIPE_SRC (object);

  switch (prop_id) {
    case PROP_LISTEN_TO:
      GST_OBJECT_LOCK (src);
      g_value_set_string (value, src->listen_to);
      GST_OBJECT_UNLOCK (src);
      break;
    case PROP_BLOCK_SWITCH:
      g_value_set_boolean (value, src->block_switch);
      break;
    case PROP_ALLOW_RENEGOTIATION:
      g_value_set_boolean (value, src->allow_renegotiation);
      break;
    case PROP_STREAM_SYNC:
      g_value_set_enum (value, src->stream_sync);
      break;
    case PROP_ACCEPT_EVENTS:
      g_value_set_boolean (value, src->accept_events);
      break;
    case PROP_ACCEPT_EOS_EVENT:
      g_value_set_boolean (value, src->accept_eos_event);
      break;
    default:
      G_OBJECT_CLASS (gst_inter_pipe_src_parent_class)->get_property (object,
          prop_id, value, pspec);
      break;
  }
}

static void
gst_inter_pipe_src_serial_event_free (GstInterPipeSrcSerialEvent * pending)
{
  gst_event_unref (pending->event);
  g_free (pending);
}

/* The appsrc queue was emptied (flush) or the element stopped: whatever was
 * queued is gone, so restart the count. Events still pending were queued
 * after buffers that will not come out any more; make them due before the
 * next buffer. */
static void
gst_inter_pipe_src_reset_sequence (GstInterPipeSrc * src)
{
  GList *l;

  g_mutex_lock (&src->serial_events_lock);
  src->buffers_queued = 0;
  src->buffers_taken = 0;
  for (l = src->pending_serial_events->head; l != NULL; l = l->next)
    ((GstInterPipeSrcSerialEvent *) l->data)->after = 0;
  g_mutex_unlock (&src->serial_events_lock);
}

static void
gst_inter_pipe_src_finalize (GObject * object)
{
  GstInterPipeSrc *src;

  src = GST_INTER_PIPE_SRC (object);

  /* A listener leaves the registry when it stops, and listen_lock keeps it
   * from joining again afterwards, so there is normally nothing to leave
   * here. This is the last point at which a listener that did stay behind
   * can be taken out before it becomes a pointer to freed memory. */
  gst_inter_pipe_leave_node (GST_INTER_PIPE_ILISTENER (src));
  g_rec_mutex_clear (&src->listen_lock);

  /* Free pending serial events queue */
  g_queue_free_full (src->pending_serial_events,
      (GDestroyNotify) gst_inter_pipe_src_serial_event_free);
  g_mutex_clear (&src->serial_events_lock);

  if (src->listen_to) {
    g_free (src->listen_to);
    src->listen_to = NULL;
  }

  /* Chain up to the parent class */
  G_OBJECT_CLASS (gst_inter_pipe_src_parent_class)->finalize (object);
}

/* GstBaseSrc Implementation*/
static gboolean
gst_inter_pipe_src_start (GstBaseSrc * base)
{
  GstBaseSrcClass *basesrc_class;
  GstInterPipeSrc *src;
  gchar *listen_to;
  guint change;

  basesrc_class = GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class);
  src = GST_INTER_PIPE_SRC (base);

  if (!basesrc_class->start (base))
    goto start_fail;

  g_rec_mutex_lock (&src->listen_lock);
  change = ++src->listen_changes;

  /* Started before it joins the registry. A stop or a change of listen-to
   * made from inside the attach then acts on a started element: the stop
   * takes it out again, the listen-to is attached and not only stored. */
  src->started = TRUE;

  GST_OBJECT_LOCK (src);
  listen_to = g_strdup (src->listen_to);
  GST_OBJECT_UNLOCK (src);

  if (listen_to) {
    gboolean listening = gst_inter_pipe_src_listen_node (src, listen_to);

    if (change != src->listen_changes) {
      /* Changed from inside the attach, and that change is finished. A
       * listen-to has put the element on its node. A stop has stopped it,
       * and then this start did not happen. */
      gboolean stopped = !src->started;

      g_free (listen_to);
      g_rec_mutex_unlock (&src->listen_lock);
      if (stopped)
        goto start_fail;
      goto started;
    }
    if (!listening) {
      GST_ERROR_OBJECT (src, "Could not listen to node %s", listen_to);
      g_free (listen_to);
      /* Not started, so not in the registry either. */
      src->started = FALSE;
      gst_inter_pipe_leave_node (GST_INTER_PIPE_ILISTENER (src));
      g_rec_mutex_unlock (&src->listen_lock);
      goto start_fail;
    }
    GST_INFO_OBJECT (src, "Listening to node %s", listen_to);
    GST_OBJECT_LOCK (src);
    src->listening = TRUE;
    GST_OBJECT_UNLOCK (src);
  }
  /* else: valid to be started but not listening (yet) */
  g_free (listen_to);

  g_rec_mutex_unlock (&src->listen_lock);

started:

  if (GST_INTER_PIPE_SRC_RESTART_TIMESTAMP == src->stream_sync)
    gst_base_src_set_do_timestamp (base, TRUE);

  return TRUE;
start_fail:
  return FALSE;
}

static gboolean
gst_inter_pipe_src_stop (GstBaseSrc * base)
{
  GstBaseSrcClass *basesrc_class;
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstInterPipeIListener *listener;
  gboolean blocking;
  gboolean was_listening;
  gchar *listen_to;

  basesrc_class = GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class);
  src = GST_INTER_PIPE_SRC (base);
  appsrc = GST_APP_SRC (src);
  listener = GST_INTER_PIPE_ILISTENER (src);

  g_object_get(G_OBJECT(appsrc), "block", &blocking, NULL);
  if (blocking) {
    gst_app_src_end_of_stream(GST_APP_SRC(appsrc));
  }

  g_rec_mutex_lock (&src->listen_lock);
  src->listen_changes++;
  src->started = FALSE;

  GST_OBJECT_LOCK (src);
  was_listening = src->listening;
  listen_to = g_strdup (src->listen_to);
  src->listening = FALSE;
  GST_OBJECT_UNLOCK (src);

  if (was_listening)
    GST_INFO_OBJECT (src, "Removing listener from node %s", listen_to);
  g_free (listen_to);

  /* Whether or not it counts as listening: a stop made from inside a start
   * or a listen-to that is still attaching finds the element in the
   * registry before that flag is set, and has to take it out. A change of
   * listen-to made from inside this call finds a stopped element and only
   * stores the name. */
  gst_inter_pipe_leave_node (listener);
  g_rec_mutex_unlock (&src->listen_lock);

  /* Drop the negotiated appsrc caps so a restart or reconnect renegotiates
   * cleanly. Otherwise a stale caps set lingers and an
   * allow-renegotiation=false listener refuses the producer's caps when it
   * comes back; the next buffer re-establishes caps (see
   * gst_inter_pipe_sink_push_to_listener). */
  gst_app_src_set_caps (appsrc, NULL);
  src->caps_primed = FALSE;
  gst_inter_pipe_src_reset_sequence (src);

  return basesrc_class->stop (base);
}

/* Defer negotiation until the producer's caps have been primed onto this
 * listener (gst_inter_pipe_src_set_caps sets caps_primed and marks the source
 * pad for reconfigure). On a cold attach to an already-running producer, the
 * base source's create loop can run negotiate() before those caps have
 * propagated; the default basesrc negotiate would then query the (unprimed)
 * downstream and, when a consumer element advertises an unfixated field — e.g.
 * a videocrop offering a width/height range — fail to fixate and post
 * not-negotiated, killing the leg even though the producer is delivering fixed
 * caps. Returning TRUE here without forcing caps lets the loop proceed; appsrc
 * blocks for the first buffer, by which time set_caps() has primed the caps and
 * the marked reconfigure drives a real negotiation that fixates correctly. */
static gboolean
gst_inter_pipe_src_negotiate (GstBaseSrc * base)
{
  GstInterPipeSrc *src = GST_INTER_PIPE_SRC (base);

  if (!src->caps_primed) {
    GST_DEBUG_OBJECT (src,
        "Caps not primed yet; deferring negotiation until the producer caps "
        "arrive (avoids not-negotiated against an unfixated downstream on cold "
        "attach)");
    return TRUE;
  }

  return GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class)->negotiate (base);
}

static gboolean
gst_inter_pipe_src_event (GstBaseSrc * base, GstEvent * event)
{
  GstBaseSrcClass *basesrc_class;
  GstInterPipeSrc *src;
  GstInterPipeINode *node;
  gchar *listen_to;

  basesrc_class = GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class);
  src = GST_INTER_PIPE_SRC (base);

  /* Snapshot listen_to under the object lock: a concurrent property set may be
   * freeing/replacing it, and gst_inter_pipe_get_node would otherwise read a
   * dangling pointer. */
  GST_OBJECT_LOCK (src);
  listen_to = g_strdup (src->listen_to);
  GST_OBJECT_UNLOCK (src);

  node = listen_to ? gst_inter_pipe_get_node (listen_to) : NULL;
  g_free (listen_to);

  if (GST_EVENT_IS_UPSTREAM (event)) {

    GST_INFO_OBJECT (src, "Incoming upstream event %s",
        GST_EVENT_TYPE_NAME (event));

    if (node) {
      gst_inter_pipe_inode_receive_event (node, gst_event_ref (event));
    } else
      GST_WARNING_OBJECT (src, "Node doesn't exist, event won't be forwarded");
  }

  if (node)
    gst_object_unref (node);

  /* A flush empties the appsrc queue. */
  if (GST_EVENT_TYPE (event) == GST_EVENT_FLUSH_STOP)
    gst_inter_pipe_src_reset_sequence (src);

  return basesrc_class->event (base, event);
}

#if GST_CHECK_VERSION (1, 20, 0)
/* Whether a buffer taken out of the queue is known by the same as the one of
 * a push. With do-timestamp appsrc sets the timestamps of what it hands out,
 * so they tell nothing. Takes the object lock. */
static gboolean
gst_inter_pipe_src_same_buffer (GstInterPipeSrc * src,
    const GstInterPipeSrcBufferId * a, const GstInterPipeSrcBufferId * b)
{
  if (a->memory != b->memory)
    return FALSE;

  if (gst_base_src_get_do_timestamp (GST_BASE_SRC (src)))
    return TRUE;

  return a->pts == b->pts && a->dts == b->dts;
}

/* leaky-type=upstream: of the buffers counted as queued, only so many were
 * accepted. The others were refused and never were in the sequence: they stop
 * counting, and an event forwarded after one follows the last buffer
 * accepted. Called with serial_events_lock held. */
static void
gst_inter_pipe_src_forget_refused_buffers (GstInterPipeSrc * src,
    guint64 accepted)
{
  GList *l;

  if (src->buffers_queued <= accepted)
    return;

  GST_DEBUG_OBJECT (src, "The queue refused %" G_GUINT64_FORMAT
      " incoming buffers", src->buffers_queued - accepted);
  src->buffers_queued = accepted;
  for (l = src->pending_serial_events->head; l != NULL; l = l->next) {
    GstInterPipeSrcSerialEvent *pending = l->data;

    pending->after = MIN (pending->after, src->buffers_queued);
  }
}
#endif

/* Works out the place in the sequence of the buffer create() has just taken
 * out of the appsrc queue, which decides the events to send ahead of it.
 *
 * Counting the buffers taken is not enough, because buffers leave the queue
 * without passing through create(): a leaky-type drops one when a queue limit
 * is reached and reports the push as successful, and a flush sent to the
 * element empties the queue. Every event behind such a buffer would be sent
 * one buffer late, or not at all once the stream ends.
 *
 * What the queue loses, it loses at one end, and the leaky type tells which:
 *
 * - leaky-type=upstream refuses the incoming buffer, the newest one. The
 *   buffers that come out are consecutive, so this one follows the last, and
 *   the refused ones stop counting as queued: buffers_queued is brought to
 *   the buffers taken and those still queued. It is only lowered while a
 *   push under way may account for the difference.
 * - Otherwise the oldest buffers go, by leaky-type=downstream or by a flush.
 *   The queue then holds the newest ones without a gap, and the buffer taken
 *   is the one before those: its place is buffers_queued less the buffers
 *   still queued.
 *
 * A push under way has not been counted in buffers_queued, and its buffer
 * may be in the queue already, or be the one taken. Then the place is one
 * more. Two things tell:
 *
 * - The buffer taken is the one of that push: it is known by the same and
 *   nothing is queued behind it. That is certain unless the buffer of the
 *   push before it has the same memory, as the same buffer sent again has
 *   and a copy of it with other timestamps, or was pushed again after one
 *   that a queue with leaky-type=upstream refused.
 * - The place would otherwise be one that was taken before.
 *
 * Failing both, the push is taken not to have queued its buffer yet. That is
 * wrong when the queue is leaky-type=downstream and the push has dropped a
 * buffer while its own is still queued behind others. It can also be wrong
 * when buffers_taken is, or when the buffer of the push is not recognised:
 * because the one before it has the same memory (leaky-type=downstream goes
 * by the match all the same, which is then wrong if the push has queued
 * nothing yet), because its timestamps were written between the push and
 * here, or because appsrc copied it and its memory is not shared.
 *
 * The queue also goes on changing between create() taking the buffer and
 * this call, and a buffer queued, dropped or refused in that time, or a push
 * counted, is taken to have come before the buffer.
 *
 * Any of these sends an event next to the buffer one buffer early or late.
 * It ends with the next buffer whose place is certain: one taken with no
 * push under way, or the one of the push under way, recognised.
 *
 * All of it goes by the number of buffers appsrc says it holds. Before
 * GStreamer 1.24.10 a queue with leaky-type=downstream can say too many: the
 * first buffer handed out after a drop is copied if it is not writable, to
 * be marked as a discontinuity, and is then taken off the count through the
 * pointer to the buffer the copy replaced, which may be gone. A buffer left
 * on the count stays there, so on those versions events can come out late
 * with that queue and go on doing so.
 *
 * Called from create() with serial_events_lock held. */
static void
gst_inter_pipe_src_place_taken_buffer (GstInterPipeSrc * src,
    GstBuffer * taken)
{
#if GST_CHECK_VERSION (1, 20, 0)
  GstAppSrc *appsrc = GST_APP_SRC (src);
  guint64 level = gst_app_src_get_current_level_buffers (appsrc);
  GstAppLeakyType leaky = gst_app_src_get_leaky_type (appsrc);
  gboolean took_pushing = FALSE;
  guint64 place;

  if (src->pushing && level == 0) {
    GstInterPipeSrcBufferId id;

    gst_inter_pipe_src_identify_buffer (taken, &id);
    took_pushing = gst_inter_pipe_src_same_buffer (src, &id, &src->pushing_id);
  }

  if (leaky == GST_APP_LEAKY_TYPE_UPSTREAM) {
    guint64 accepted;

    src->buffers_taken++;
    accepted = src->buffers_taken + level;
    if (took_pushing && !src->pushing_repeated) {
      /* The buffer of the push under way is accepted and not counted. */
      accepted--;
      src->buffers_queued = MAX (src->buffers_queued, accepted);
    } else if (!src->pushing) {
      /* Every push is counted, so no less than this were accepted. */
      src->buffers_queued = MAX (src->buffers_queued, accepted);
    }
    gst_inter_pipe_src_forget_refused_buffers (src, accepted);
    return;
  }

  if (src->buffers_queued < level) {
    /* The count was restarted with buffers still in the queue. */
    src->buffers_taken++;
    return;
  }

  place = src->buffers_queued - level;
  if (src->pushing) {
    if (took_pushing && !src->pushing_repeated)
      place++;
    else if (place <= src->buffers_taken)
      place++;
    else if (took_pushing && leaky == GST_APP_LEAKY_TYPE_DOWNSTREAM)
      place++;
  }

  if (place != src->buffers_taken + 1)
    GST_DEBUG_OBJECT (src, "Buffer %" G_GUINT64_FORMAT " follows buffer %"
        G_GUINT64_FORMAT, place, src->buffers_taken);
  src->buffers_taken = place;
#else
  src->buffers_taken++;
#endif
}

/* Counts the buffer of a push that has returned. Called with
 * serial_events_lock held, by the thread that pushed. */
static void
gst_inter_pipe_src_count_queued_buffer (GstInterPipeSrc * src,
    gboolean flushed)
{
#if GST_CHECK_VERSION (1, 20, 0)
  if (flushed) {
    /* A flush went by while the push was under way and has counted what was
     * queued as gone. The buffer counts only if it came after: it is in the
     * queue now, or create() has taken it. */
    guint64 present = src->buffers_taken +
        gst_app_src_get_current_level_buffers (GST_APP_SRC (src));

    if (present > src->buffers_queued)
      src->buffers_queued = present;
    return;
  }
#endif

  src->buffers_queued++;
}

/* A flush sent to the element empties the appsrc queue. Every buffer counted
 * as queued is gone with it, so the next one taken follows them all. Without
 * this a buffer taken right after the flush, before its push has returned,
 * could not be told from the last one queued before the flush. */
static gboolean
gst_inter_pipe_src_send_event (GstElement * element, GstEvent * event)
{
  GstInterPipeSrc *src = GST_INTER_PIPE_SRC (element);
  GstPad *srcpad = GST_INTER_PIPE_SRC_PAD (src);
  gboolean ret;

  if (GST_EVENT_TYPE (event) != GST_EVENT_FLUSH_STOP)
    return GST_ELEMENT_CLASS (gst_inter_pipe_src_parent_class)->send_event
        (element, event);

  /* The base class takes the stream lock to stop the flush. Take it from
   * here on, so that create() is not between taking a buffer and placing
   * it, and takes none before this is done. */
  GST_PAD_STREAM_LOCK (srcpad);

  g_mutex_lock (&src->serial_events_lock);
  src->buffers_taken = MAX (src->buffers_taken, src->buffers_queued);
  src->flushes++;
  g_mutex_unlock (&src->serial_events_lock);

  ret = GST_ELEMENT_CLASS (gst_inter_pipe_src_parent_class)->send_event
      (element, event);

#if GST_CHECK_VERSION (1, 20, 0)
  /* The queue was emptied some time after the count above, and a push that
   * had queued its buffer before the flush may have counted it in between.
   * Whatever is counted by now and is not in the queue is gone as well. */
  g_mutex_lock (&src->serial_events_lock);
  {
    GstAppSrc *appsrc = GST_APP_SRC (src);
    guint64 level = gst_app_src_get_current_level_buffers (appsrc);

    if (gst_app_src_get_leaky_type (appsrc) == GST_APP_LEAKY_TYPE_UPSTREAM)
      gst_inter_pipe_src_forget_refused_buffers (src,
          src->buffers_taken + level);
    else if (src->buffers_queued >= level)
      src->buffers_taken = MAX (src->buffers_taken,
          src->buffers_queued - level);
  }
  g_mutex_unlock (&src->serial_events_lock);
#endif

  GST_PAD_STREAM_UNLOCK (srcpad);

  return ret;
}

static GstFlowReturn
gst_inter_pipe_src_create (GstBaseSrc * base, guint64 offset, guint size,
    GstBuffer ** buf)
{
  GstInterPipeSrc *src;
  GstEvent *serial_event;
  GQueue due_events = G_QUEUE_INIT;
  GstPad *srcpad;
  GstFlowReturn ret;

  src = GST_INTER_PIPE_SRC (base);
  srcpad = GST_INTER_PIPE_SRC_PAD (src);

  ret =
      GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class)->create (base,
      offset, size, buf);

  if (ret != GST_FLOW_OK) {
    GST_LOG_OBJECT (src, "parent create() returned %s",
        gst_flow_get_name (ret));
    return ret;
  }

  GST_LOG_OBJECT (src,
      "Dequeue buffer %p with timestamp (PTS) %" GST_TIME_FORMAT, *buf,
      GST_TIME_ARGS (GST_BUFFER_PTS (*buf)));

  /* The producer's pipeline usually settles its latency after this element's
   * pipeline has already computed its own (a live source that connects late,
   * a decoder that reports latency once it has caps). When the producer's
   * render delay moves, ask this pipeline to recompute so the LATENCY answer
   * in gst_inter_pipe_src_query is re-read. Restart-ts re-stamps on arrival
   * and never needs it.
   *
   * Only when flagged (attach, or the node reported a new latency), and here
   * on this element's own streaming thread rather than in push_buffer, which
   * runs on the producer's streaming thread under its listeners lock: the
   * node lookup takes the global nodes lock. */
  if (g_atomic_int_compare_and_exchange (&src->latency_check, 1, 0)
      && GST_INTER_PIPE_SRC_RESTART_TIMESTAMP != src->stream_sync) {
    GstClockTime latency = gst_inter_pipe_src_node_latency (src);
    gboolean changed;

    GST_OBJECT_LOCK (src);
    changed = latency != src->producer_latency;
    src->producer_latency = latency;
    GST_OBJECT_UNLOCK (src);
    if (changed) {
      GST_INFO_OBJECT (src, "Producer render latency now %" GST_TIME_FORMAT
          ", recalculating pipeline latency", GST_TIME_ARGS (latency));
      gst_inter_pipe_src_request_latency_recalculation (src);
    }
  }

  /* Send every serial event that has to precede this buffer, in order: those
   * the node forwarded before this buffer, i.e. queued while fewer buffers
   * than this one had been queued. Events the node forwarded after this buffer
   * wait for the next one. Placing events by sequence rather than by timestamp
   * keeps them in their place both at startup (stream-start and the segment
   * ahead of the first buffer) and mid-stream (a segment update between two
   * queued buffers). Decide and dequeue under the lock, but push downstream
   * after releasing it so the lock is never held across gst_pad_push_event. */
  g_mutex_lock (&src->serial_events_lock);
  gst_inter_pipe_src_place_taken_buffer (src, *buf);
  while (!g_queue_is_empty (src->pending_serial_events)) {
    GstInterPipeSrcSerialEvent *head =
        g_queue_peek_head (src->pending_serial_events);

    if (head->after >= src->buffers_taken) {
      GST_DEBUG_OBJECT (src, "Event %s follows this buffer, holding it",
          GST_EVENT_TYPE_NAME (head->event));
      break;
    }
    g_queue_pop_head (src->pending_serial_events);
    g_queue_push_tail (&due_events, head->event);
    g_free (head);
  }
  g_mutex_unlock (&src->serial_events_lock);

  while ((serial_event = g_queue_pop_head (&due_events)) != NULL) {
    if (GST_EVENT_TYPE (serial_event) == GST_EVENT_SEGMENT
        && GST_INTER_PIPE_SRC_RESTART_TIMESTAMP == src->stream_sync)
      serial_event = gst_inter_pipe_src_own_segment (src, serial_event);

    GST_DEBUG_OBJECT (src, "Sending Serial Event %s",
        GST_EVENT_TYPE_NAME (serial_event));
    gst_pad_push_event (srcpad, serial_event);
  }

  return ret;
}

/* restart-ts re-stamps every buffer with this element's running time, so the
 * producer's segment describes a timeline these buffers no longer use. A
 * producer whose segment does not start at 0 (an encoder that offsets its
 * timestamps so DTS never goes negative, say) would make every downstream
 * element clip the re-stamped buffers as out of segment. Send this element's
 * own segment instead, which is the one the re-stamped buffers belong to. It
 * is not simply dropped: a forwarded FLUSH_STOP clears the sticky segment
 * downstream, and the producer's segment after it is what restores one.
 * Takes ownership of the producer's segment event. */
static GstEvent *
gst_inter_pipe_src_own_segment (GstInterPipeSrc * src, GstEvent * producer)
{
  GstBaseSrc *base = GST_BASE_SRC (src);
  GstEvent *own;

  GST_OBJECT_LOCK (src);
  own = gst_event_new_segment (&base->segment);
  GST_OBJECT_UNLOCK (src);

  gst_event_set_seqnum (own, gst_event_get_seqnum (producer));
  GST_DEBUG_OBJECT (src, "Replacing producer %" GST_PTR_FORMAT " with %"
      GST_PTR_FORMAT, producer, own);
  gst_event_unref (producer);

  return own;
}

static void
gst_inter_pipe_src_latency_changed (GstInterPipeIListener * iface)
{
  GstInterPipeSrc *src = GST_INTER_PIPE_SRC (iface);

  /* Called from the producer's pipeline, maybe under the node's listeners
   * lock: only flag it, create() does the work. */
  g_atomic_int_set (&src->latency_check, 1);
}

/* GstInterPipeIListener Implementation */
static void
gst_inter_pipe_ilistener_init (GstInterPipeIListenerInterface * iface)
{
  iface->get_name = gst_inter_pipe_src_get_name;
  iface->node_added = gst_inter_pipe_src_node_added;
  iface->node_removed = gst_inter_pipe_src_node_removed;
  iface->get_caps = gst_inter_pipe_src_get_caps;
  iface->is_negotiated = gst_inter_pipe_src_is_negotiated;
  iface->set_caps = gst_inter_pipe_src_set_caps;
  iface->push_buffer = gst_inter_pipe_src_push_buffer;
  iface->push_event = gst_inter_pipe_src_push_event;
  iface->query = gst_inter_pipe_src_push_query;
  iface->send_eos = gst_inter_pipe_src_send_eos;
  iface->latency_changed = gst_inter_pipe_src_latency_changed;
}

static const gchar *
gst_inter_pipe_src_get_name (GstInterPipeIListener * iface)
{
  return GST_OBJECT_NAME (iface);
}

static gboolean
gst_inter_pipe_src_node_added (GstInterPipeIListener * iface,
    const gchar * node_name)
{
  GstInterPipeSrc *src;
  gboolean match;

  src = GST_INTER_PIPE_SRC (iface);

  GST_INFO_OBJECT (src, "Node %s registered. Listening.", node_name);

  GST_OBJECT_LOCK (src);
  match = (g_strcmp0 (src->listen_to, node_name) == 0);
  GST_OBJECT_UNLOCK (src);

  if (match) {
    gst_inter_pipe_src_listen_node (src, node_name);
  }

  return TRUE;
}

static gboolean
gst_inter_pipe_src_node_removed (GstInterPipeIListener * iface,
    const gchar * node_name)
{
  GstInterPipeSrc *src;
  gboolean match;

  src = GST_INTER_PIPE_SRC (iface);

  GST_OBJECT_LOCK (src);
  match = (g_strcmp0 (src->listen_to, node_name) == 0);
  GST_OBJECT_UNLOCK (src);

  /* The registry has already detached this listener from the node. It stays
   * registered, so it is told when a node with this name comes back. */
  if (match)
    GST_INFO_OBJECT (src, "Node %s removed. Waiting for it to return.",
        node_name);

  return TRUE;
}

static GstCaps *
gst_inter_pipe_src_get_caps (GstInterPipeIListener * iface,
    gboolean * negotiated)
{
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstCaps *appcaps;

  src = GST_INTER_PIPE_SRC (iface);
  appsrc = GST_APP_SRC (src);
  *negotiated = FALSE;

  appcaps = gst_app_src_get_caps (appsrc);
  if (appcaps) {
    *negotiated = TRUE;
    if (!src->allow_renegotiation)
      goto out;
    gst_caps_unref (appcaps);
  }

  appcaps = gst_pad_peer_query_caps (GST_INTER_PIPE_SRC_PAD (src), NULL);

out:
  GST_DEBUG_OBJECT (src, "Reporting caps %" GST_PTR_FORMAT " (negotiated: %d)",
      appcaps, *negotiated);
  return appcaps;
}

static gboolean
gst_inter_pipe_src_is_negotiated (GstInterPipeIListener * iface)
{
  GstInterPipeSrc *src = GST_INTER_PIPE_SRC (iface);

  /* Cheap, no downstream caps query: this is on the per-buffer path. The flag
   * is cleared on every (re)attach (gst_inter_pipe_src_listen_node) and on stop
   * so a node switch re-primes caps from the new node. */
  return src->caps_primed;
}

static gboolean
gst_inter_pipe_src_set_caps (GstInterPipeIListener * iface,
    const GstCaps * caps)
{
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstCaps *appcaps;

  src = GST_INTER_PIPE_SRC (iface);
  appsrc = GST_APP_SRC (src);

  appcaps = gst_app_src_get_caps (appsrc);
  if (appcaps && !src->allow_renegotiation)
    goto allow_renegotiation_disabled;

  GST_INFO_OBJECT (src, "Setting listener caps %" GST_PTR_FORMAT
      " (previous: %" GST_PTR_FORMAT ")", caps, appcaps);

  if (appcaps)
    gst_caps_unref (appcaps);

  gst_app_src_set_caps (appsrc, caps);
  src->caps_primed = TRUE;

  /* On a cold attach the base source loop may have already negotiated an empty
   * state before this node had any caps, so the caps arrive after the fact.
   * Mark the source pad for reconfigure so the base source renegotiates with
   * these caps before pushing the next buffer instead of failing downstream. */
  gst_pad_mark_reconfigure (GST_INTER_PIPE_SRC_PAD (src));
  GST_INFO_OBJECT (src, "Marked source pad for reconfigure after caps update");

  return TRUE;

allow_renegotiation_disabled:
  {
    GST_ERROR_OBJECT (src,
        "Renegotiation not allowed, current caps %" GST_PTR_FORMAT, appcaps);
    gst_caps_unref (appcaps);
    return FALSE;
  }
}

static gboolean
gst_inter_pipe_src_push_buffer (GstInterPipeIListener * iface,
    GstBuffer * buffer, guint64 basetime)
{
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstFlowReturn ret;
  guint64 srcbasetime;
  guint flushes;

  src = GST_INTER_PIPE_SRC (iface);
  appsrc = GST_APP_SRC (src);

  GST_LOG_OBJECT (src, "Incoming buffer: %p", buffer);

  if (GST_STATE (GST_ELEMENT (appsrc)) < GST_STATE_PAUSED) {
    gst_buffer_unref (buffer);
    goto out;
  }

  if (GST_INTER_PIPE_SRC_COMPENSATE_TIMESTAMP == src->stream_sync) {
    guint64 difftime;

    buffer = gst_buffer_make_writable (buffer);

    srcbasetime = gst_element_get_base_time (GST_ELEMENT (appsrc));

    GST_LOG_OBJECT (src, "Incoming Buffer timestamp (pts): %" GST_TIME_FORMAT,
        GST_TIME_ARGS (GST_BUFFER_PTS (buffer)));
    GST_LOG_OBJECT (src, "My Base Time: %" GST_TIME_FORMAT,
        GST_TIME_ARGS (srcbasetime));
    GST_LOG_OBJECT (src, "Node Base Time: %" GST_TIME_FORMAT,
        GST_TIME_ARGS (basetime));

    if (GST_STATE (src) == GST_STATE_PLAYING) {
      if (srcbasetime > basetime) {
        difftime = srcbasetime - basetime;
        /* Shift timestamps back into this pipeline's running time. Only adjust
         * valid timestamps, and guard each subtraction against underflow: a
         * valid PTS smaller than the offset cannot be synchronized yet so the
         * buffer is dropped, while DTS (which may be below PTS for reordered
         * streams) is clamped to zero. */
        if (GST_CLOCK_TIME_IS_VALID (GST_BUFFER_PTS (buffer))) {
          if (GST_BUFFER_PTS (buffer) >= difftime) {
            GST_BUFFER_PTS (buffer) = GST_BUFFER_PTS (buffer) - difftime;
          } else {
            gst_buffer_unref (buffer);
            goto nosync;
          }
        }
        if (GST_CLOCK_TIME_IS_VALID (GST_BUFFER_DTS (buffer))) {
          GST_BUFFER_DTS (buffer) =
              (GST_BUFFER_DTS (buffer) >= difftime) ?
              GST_BUFFER_DTS (buffer) - difftime : 0;
        }
      } else {
        difftime = basetime - srcbasetime;
        if (GST_CLOCK_TIME_IS_VALID (GST_BUFFER_PTS (buffer)))
          GST_BUFFER_PTS (buffer) = GST_BUFFER_PTS (buffer) + difftime;
        if (GST_CLOCK_TIME_IS_VALID (GST_BUFFER_DTS (buffer)))
          GST_BUFFER_DTS (buffer) = GST_BUFFER_DTS (buffer) + difftime;
      }
    } else {
      /* srcbasetime is only valid when PLAYING, no adjustment can be done */
      GST_LOG_OBJECT (src, "Not PLAYING state yet");
      gst_buffer_unref (buffer);
      goto nosync;
    }

    GST_LOG_OBJECT (src,
        "Calculated Buffer Timestamp (PTS): %" GST_TIME_FORMAT,
        GST_TIME_ARGS (GST_BUFFER_PTS (buffer)));
  } else if (GST_INTER_PIPE_SRC_RESTART_TIMESTAMP == src->stream_sync) {
    if (GST_STATE (src) == GST_STATE_PLAYING) {
      /* Remove the incoming timestamp to be generated according this basetime.
       * The other listeners hold this buffer too and keep theirs. */
      buffer = gst_buffer_make_writable (buffer);
      GST_BUFFER_PTS (buffer) = GST_CLOCK_TIME_NONE;
      GST_BUFFER_DTS (buffer) = GST_CLOCK_TIME_NONE;
    } else {
      /*
       * appsrc requires srcbasetime to re-timestamp buffers, and srcbasetime
       * is only valid when PLAYING.
       */
      GST_LOG_OBJECT (src, "Not PLAYING state yet");
      gst_buffer_unref (buffer);
      goto nosync;
    }
  }

  /* The push hands the buffer over, and create() can take it out of the queue
   * before this thread gets to count it. Leave word that a push is under
   * way, and of its buffer, for create() to place what it takes by.
   *
   * The lock is not held across the push. The push can wait for room in the
   * queue, which create() makes, and it runs the application's handlers of
   * the queue's signals, which can flush the element. */
  g_mutex_lock (&src->serial_events_lock);
  src->pushing = TRUE;
  gst_inter_pipe_src_identify_buffer (buffer, &src->pushing_id);
  /* By the memory alone. The timestamps of a buffer sent again need not be
   * what they were a push ago: the base class gives the first buffer after a
   * live element starts playing a timestamp if it has none, and writes it to
   * the buffer the producer still holds. Taking two buffers for the same
   * when they are not only costs the certainty, as it does for buffers
   * without memory, which all count as the same. Taking them for different
   * when they are the same misplaces every event from there on. */
  src->pushing_repeated = src->pushing_id.memory == src->queued_id.memory;
  flushes = src->flushes;
  g_mutex_unlock (&src->serial_events_lock);

  ret = gst_app_src_push_buffer (appsrc, buffer);

  /* push_event runs on this same thread, so an event the node forwards after
   * this buffer is queued after this count and placed after the buffer. */
  g_mutex_lock (&src->serial_events_lock);
  src->pushing = FALSE;
  if (ret == GST_FLOW_OK) {
    src->queued_id = src->pushing_id;
    gst_inter_pipe_src_count_queued_buffer (src, flushes != src->flushes);
  }
  g_mutex_unlock (&src->serial_events_lock);

  if (ret != GST_FLOW_OK)
    return FALSE;
out:
  return TRUE;

nosync:
  {
    /* DEBUG, not WARNING: this fires once per buffer while the element is not
     * yet PLAYING (cold start / reconnect), which would otherwise flood the log
     * at the frame rate. */
    GST_DEBUG_OBJECT (src, "Buffers running time can not be synchronized yet"
        " with the interpipesrc running time");
    return FALSE;
  }

}

static gboolean
gst_inter_pipe_src_push_event (GstInterPipeIListener * iface, GstEvent * event,
    guint64 basetime)
{
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstPad *srcpad;
  GstInterPipeSrcSerialEvent *pending;
  guint64 srcbasetime;
  gboolean ret = TRUE;

  src = GST_INTER_PIPE_SRC (iface);
  appsrc = GST_APP_SRC (src);
  srcpad = GST_INTER_PIPE_SRC_PAD (src);

  if (!src->accept_events)
    goto no_events;

  if (!GST_EVENT_IS_SERIALIZED (event)) {

    GST_INFO_OBJECT (src, "Incoming non-serialized event %s",
        GST_EVENT_TYPE_NAME (event));

    ret = gst_pad_push_event (srcpad, event);
  } else {

    event = gst_event_make_writable (event);

    /* The node stamps the event with its last buffer's timestamp. Keep it
     * consistent with the buffers: only compensate-ts moves them into this
     * element's running time. (Ordering does not depend on it, see
     * create.) */
    if (GST_INTER_PIPE_SRC_COMPENSATE_TIMESTAMP == src->stream_sync) {
      srcbasetime = gst_element_get_base_time (GST_ELEMENT (appsrc));

      if (srcbasetime > basetime) {
        if (GST_EVENT_TIMESTAMP (event) > (srcbasetime - basetime))
          GST_EVENT_TIMESTAMP (event) =
              GST_EVENT_TIMESTAMP (event) - (srcbasetime - basetime);
        else
          GST_EVENT_TIMESTAMP (event) = 0;
      } else {
        GST_EVENT_TIMESTAMP (event) =
            GST_EVENT_TIMESTAMP (event) + (basetime - srcbasetime);
      }
    }

    GST_DEBUG_OBJECT (src,
        "Event %s with calculated timestamp %" GST_TIME_FORMAT
        " enqueued on serial pending events", GST_EVENT_TYPE_NAME (event),
        GST_TIME_ARGS (GST_EVENT_TIMESTAMP (event)));

    pending = g_new (GstInterPipeSrcSerialEvent, 1);
    pending->event = event;
    g_mutex_lock (&src->serial_events_lock);
    pending->after = src->buffers_queued;
    g_queue_push_tail (src->pending_serial_events, pending);
    g_mutex_unlock (&src->serial_events_lock);
  }
  return ret;
no_events:
  {
    GST_DEBUG_OBJECT (src,
        "The interpipesrc is not currently processing the incoming events "
        "because the accept incoming events property is set to FALSE");
    gst_event_unref (event);
    return TRUE;
  }
}


static gboolean
gst_inter_pipe_src_send_eos (GstInterPipeIListener * iface)
{
  GstInterPipeSrc *src;
  GstAppSrc *appsrc;
  GstFlowReturn ret;

  src = GST_INTER_PIPE_SRC (iface);
  appsrc = GST_APP_SRC (src);

  if (src->accept_eos_event) {
    GST_LOG_OBJECT (src, "Sending EOS event");
    ret = gst_app_src_end_of_stream (appsrc);
    if (ret != GST_FLOW_OK)
      return FALSE;
  }
  return TRUE;
}


/* How long after its running time the producer's interpipesink hands a
 * buffer over, or 0 when it is not clock-synced. A `sync=true` base sink
 * waits for running time + latency + ts-offset - render-delay, so under
 * compensate-ts (and passthrough) every buffer reaches this element that much
 * behind its running time. */
static GstClockTime
gst_inter_pipe_src_node_latency (GstInterPipeSrc * src)
{
  GstInterPipeINode *node;
  GstClockTime latency = 0;
  gchar *listen_to;

  GST_OBJECT_LOCK (src);
  listen_to = g_strdup (src->listen_to);
  GST_OBJECT_UNLOCK (src);

  node = listen_to ? gst_inter_pipe_get_node (listen_to) : NULL;
  g_free (listen_to);
  if (!node)
    return 0;

  if (GST_IS_BASE_SINK (node)) {
    GstBaseSink *sink = GST_BASE_SINK (node);

    if (gst_base_sink_get_sync (sink)) {
      GstClockTime render_delay = gst_base_sink_get_render_delay (sink);
      GstClockTimeDiff delay;

      latency = gst_base_sink_get_latency (sink);
      if (!GST_CLOCK_TIME_IS_VALID (latency))
        latency = 0;
      delay = (GstClockTimeDiff) latency + gst_base_sink_get_ts_offset (sink);
      if (GST_CLOCK_TIME_IS_VALID (render_delay))
        delay -= (GstClockTimeDiff) render_delay;
      latency = delay > 0 ? (GstClockTime) delay : 0;
    }
  }
  gst_object_unref (node);
  return latency;
}

static void
gst_inter_pipe_src_recalculate_latency (GstElement * element,
    gpointer user_data)
{
  gst_bin_recalculate_latency (GST_BIN (element));
}

/* GstBin only recomputes latency on a state change; a LATENCY message is left
 * to the application, and gstd does not handle it. Recalculate on the
 * top-level bin ourselves, off this streaming thread: the recalculation
 * queries and re-configures every sink, which must not run inside a buffer
 * flow. */
static void
gst_inter_pipe_src_request_latency_recalculation (GstInterPipeSrc * src)
{
  GstObject *top = gst_object_ref (GST_OBJECT (src));
  GstObject *parent;

  while ((parent = gst_object_get_parent (top)) != NULL) {
    gst_object_unref (top);
    top = parent;
  }
  if (GST_IS_BIN (top))
    gst_element_call_async (GST_ELEMENT (top),
        gst_inter_pipe_src_recalculate_latency, NULL, NULL);
  else
    gst_element_post_message (GST_ELEMENT (src),
        gst_message_new_latency (GST_OBJECT (src)));
  gst_object_unref (top);
}

static gboolean
gst_inter_pipe_src_query (GstBaseSrc * base, GstQuery * query)
{
  GstInterPipeSrc *src = GST_INTER_PIPE_SRC (base);
  gboolean ret;

  ret = GST_BASE_SRC_CLASS (gst_inter_pipe_src_parent_class)->query (base,
      query);

  if (ret && GST_QUERY_TYPE (query) == GST_QUERY_LATENCY) {
    gboolean live;
    guint64 configured_min, configured_max;
    GstClockTime min, max, producer = 0;

    gst_query_parse_latency (query, &live, &min, &max);

    /* Buffers wait in the appsrc queue until this element's streaming thread
     * takes them, so how long data can be held here is unbounded. appsrc
     * answers the base class default (max == min) unless its latency was
     * configured (it applies max-latency only together with min-latency), and
     * max == min would leave downstream no room for its own latency: a sink's
     * processing deadline would be refused with a "please add queues"
     * warning. Keep a configured bound as is. */
    gst_app_src_get_latency (GST_APP_SRC (src), &configured_min,
        &configured_max);
    if (live && configured_min == G_MAXUINT64)
      max = GST_CLOCK_TIME_NONE;

    /* Report the producer's render delay as upstream latency of this live
     * source. Without it a consumer pipeline believes buffers are due the
     * moment they are produced and treats every one as that much late: a
     * fallbackswitch drops them as trailing once the producer's delay exceeds
     * its timeout, and every clock-synced element downstream mis-schedules
     * them. */
    if (GST_INTER_PIPE_SRC_RESTART_TIMESTAMP != src->stream_sync) {
      producer = gst_inter_pipe_src_node_latency (src);
      if (live) {
        min += producer;
        if (GST_CLOCK_TIME_IS_VALID (max))
          max += producer;
      }
      /* Answering does not touch producer_latency: a query is not proof the
       * pipeline applied the value (an application can query at any time),
       * and recording it here would hide a change create() still has to
       * apply. */
    }
    gst_query_set_latency (query, live, min, max);
    GST_DEBUG_OBJECT (src, "Latency query: live %d, min %" GST_TIME_FORMAT
        " (producer %" GST_TIME_FORMAT "), max %" GST_TIME_FORMAT, live,
        GST_TIME_ARGS (min), GST_TIME_ARGS (producer), GST_TIME_ARGS (max));
  }

  return ret;
}

static gboolean
gst_inter_pipe_src_push_query (GstInterPipeIListener * iface, GstQuery * query)
{
  GstInterPipeSrc *src;
  GstPad *srcpad;
  GstPad *peerpad;
  gboolean ret = TRUE;

  src = GST_INTER_PIPE_SRC (iface);
  srcpad = GST_INTER_PIPE_SRC_PAD (GST_APP_SRC (src));

  peerpad = gst_pad_get_peer (srcpad);
  if (!peerpad) {
    ret = FALSE;
    goto out;
  }

  ret = gst_pad_query (peerpad, query);

  gst_object_unref (peerpad);

out:
  return ret;
}


static gboolean
gst_inter_pipe_src_listen_node (GstInterPipeSrc * src, const gchar * node_name)
{
  GstInterPipeIListener *listener;
  gboolean overtaken = FALSE;

  listener = GST_INTER_PIPE_ILISTENER (src);

  if (!src->first_switch && src->block_switch)
    goto block_switch;

  if (src->first_switch)
    src->first_switch = FALSE;

  /* New attachment: force caps to be re-primed from the new node's first
   * buffer (the node may publish different caps than the previous one). */
  src->caps_primed = FALSE;

  if (!gst_inter_pipe_listen_node_full (listener, node_name, &overtaken)) {
    gchar *current;

    /* A stop or another listen-to ran from inside the attach and has put
     * the listener where it belongs. Rolling back would undo it. */
    if (overtaken)
      return FALSE;

    gst_inter_pipe_leave_node (listener);

    /* Roll back to the previously configured node. Read listen_to under the
     * object lock since a concurrent property set may be replacing it. */
    GST_OBJECT_LOCK (src);
    current = g_strdup (src->listen_to);
    GST_OBJECT_UNLOCK (src);
    if (current)
      gst_inter_pipe_listen_node (listener, current);
    g_free (current);
    return FALSE;
  }

  /* A different node renders with its own delay. */
  g_atomic_int_set (&src->latency_check, 1);
  return TRUE;

block_switch:
  {
    GST_ERROR_OBJECT (src, "Can not connect to the node %s because the "
        "block-switch property is set to true", node_name);
    return FALSE;
  }
}
