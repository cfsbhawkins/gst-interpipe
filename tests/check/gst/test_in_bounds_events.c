/* GStreamer
 * Copyright (C) 2016 Erick Arroyo <erick.arroyo@ridgerun.com>
 * Copyright (C) 2016 Carlos Rodriguez <carlos.rodriguez@ridgerun.com>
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
#include <gst/app/gstappsrc.h>

/*
 * Given two independent pipelines, when an in-band downstream event reaches
 * an interpipesrc whose consumer is slower than the producer, the event is
 * sent downstream between the buffers it arrived between.
 *
 * The consumer's streaming thread is held on the first buffer, so the second
 * buffer, the event and the last two buffers all have to wait in the
 * interpipesrc, and the order they come out in is the order under test.
 */

#define N_BUFFERS 4
#define EVENT_AFTER 2
#define EVENT_MARK 100
#define EVENT_NAME "in-band-marker"

typedef struct
{
  GMutex lock;
  GCond cond;
  /* Buffers that entered the node. */
  guint at_node;
  /* What reached the end of the consumer: buffer offsets, and EVENT_MARK
   * for the event. */
  GArray *order;
  gboolean holding;
  gboolean released;
} Order;

static GstPadProbeReturn
node_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;

  g_mutex_lock (&o->lock);
  o->at_node++;
  g_cond_broadcast (&o->cond);
  g_mutex_unlock (&o->lock);

  return GST_PAD_PROBE_OK;
}

/* On the interpipesrc source pad: hold the first buffer until released. */
static GstPadProbeReturn
hold_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;

  g_mutex_lock (&o->lock);
  o->holding = TRUE;
  g_cond_broadcast (&o->cond);
  while (!o->released)
    if (!g_cond_wait_until (&o->cond, &o->lock, deadline))
      break;
  g_mutex_unlock (&o->lock);

  return GST_PAD_PROBE_REMOVE;
}

static GstPadProbeReturn
record_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;
  guint64 item;

  if (GST_PAD_PROBE_INFO_TYPE (info) & GST_PAD_PROBE_TYPE_BUFFER) {
    item = GST_BUFFER_OFFSET (GST_PAD_PROBE_INFO_BUFFER (info));
  } else {
    GstEvent *event = GST_PAD_PROBE_INFO_EVENT (info);

    if (GST_EVENT_TYPE (event) != GST_EVENT_CUSTOM_DOWNSTREAM
        || !gst_event_has_name (event, EVENT_NAME))
      return GST_PAD_PROBE_OK;
    item = EVENT_MARK;
  }

  g_mutex_lock (&o->lock);
  g_array_append_val (o->order, item);
  g_cond_broadcast (&o->cond);
  g_mutex_unlock (&o->lock);

  return GST_PAD_PROBE_OK;
}

/* Push a buffer into the producer and wait until it has entered the node. A
 * pad probe runs with the pad's stream lock held, so whatever is sent to the
 * node after this returns is handled after the buffer. */
static void
push_buffer (GstElement * appsrc, Order * o, guint n)
{
  GstBuffer *buffer = gst_buffer_new_allocate (NULL, 2, NULL);
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;

  GST_BUFFER_OFFSET (buffer) = n;
  fail_unless_equals_int (gst_app_src_push_buffer (GST_APP_SRC (appsrc),
          buffer), GST_FLOW_OK);

  g_mutex_lock (&o->lock);
  while (o->at_node < n)
    if (!g_cond_wait_until (&o->cond, &o->lock, deadline))
      break;
  fail_unless (o->at_node >= n, "Buffer %u never reached the node", n);
  g_mutex_unlock (&o->lock);
}

GST_START_TEST (interpipe_in_bounds_events)
{
  GstElement *pipelinesrc;
  GstElement *pipelinesink;
  GstElement *appsrc;
  GstElement *intersink;
  GstElement *intersrc;
  GstElement *fsink;
  GstPad *pad;
  GError *error = NULL;
  Order o = { 0 };
  gint64 deadline;
  guint64 expected[N_BUFFERS + 1];
  guint i, n;

  g_mutex_init (&o.lock);
  g_cond_init (&o.cond);
  o.order = g_array_new (FALSE, FALSE, sizeof (guint64));

  /* Create one sink and one source pipelines */
  pipelinesrc = gst_pipeline_new ("src_pipe");
  pipelinesink = gst_pipeline_new ("sink_pipe");

  intersink =
      gst_parse_launch ("interpipesink name=interpipesink sync=false", &error);
  fail_if (error);

  appsrc = gst_parse_launch ("appsrc name=appsrc format=time", &error);
  fail_if (error);

  intersrc =
      gst_parse_launch
      ("interpipesrc name=interpipesrc listen-to=interpipesink format=time "
      "stream-sync=passthrough-ts", &error);
  fail_if (error);

  fsink =
      gst_parse_launch ("fakesink name=fsink sync=false async=false", &error);
  fail_if (error);

  gst_bin_add_many (GST_BIN (pipelinesrc), appsrc, intersink, NULL);
  fail_unless (gst_element_link_many (appsrc, intersink, NULL));
  gst_bin_add_many (GST_BIN (pipelinesink), intersrc, fsink, NULL);
  fail_unless (gst_element_link_many (intersrc, fsink, NULL));

  pad = gst_element_get_static_pad (intersink, "sink");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, node_probe, &o, NULL);
  gst_object_unref (pad);
  pad = gst_element_get_static_pad (intersrc, "src");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, hold_probe, &o, NULL);
  gst_object_unref (pad);
  pad = gst_element_get_static_pad (fsink, "sink");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER |
      GST_PAD_PROBE_TYPE_EVENT_DOWNSTREAM, record_probe, &o, NULL);
  gst_object_unref (pad);

  /* Play the pipelines, the consumer first so that it is listening when the
   * first buffer comes. */
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (pipelinesink,
          GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_get_state (pipelinesink,
          NULL, NULL, GST_CLOCK_TIME_NONE));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (pipelinesrc,
          GST_STATE_PLAYING));

  /* The first buffer stops the consumer's streaming thread. */
  push_buffer (appsrc, &o, 1);
  deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
  g_mutex_lock (&o.lock);
  while (!o.holding)
    if (!g_cond_wait_until (&o.cond, &o.lock, deadline))
      break;
  fail_unless (o.holding, "The consumer never received the first buffer");
  g_mutex_unlock (&o.lock);

  /* The rest queue behind it, with the event in the middle. */
  for (n = 2; n <= N_BUFFERS; n++) {
    push_buffer (appsrc, &o, n);
    if (n == EVENT_AFTER) {
      pad = gst_element_get_static_pad (intersink, "sink");
      fail_unless (gst_pad_send_event (pad,
              gst_event_new_custom (GST_EVENT_CUSTOM_DOWNSTREAM,
                  gst_structure_new_empty (EVENT_NAME))));
      gst_object_unref (pad);
    }
  }

  for (i = 0, n = 1; n <= N_BUFFERS; n++) {
    expected[i++] = n;
    if (n == EVENT_AFTER)
      expected[i++] = EVENT_MARK;
  }

  deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
  g_mutex_lock (&o.lock);
  o.released = TRUE;
  g_cond_broadcast (&o.cond);
  while (o.order->len < G_N_ELEMENTS (expected))
    if (!g_cond_wait_until (&o.cond, &o.lock, deadline))
      break;
  fail_unless_equals_int (o.order->len, G_N_ELEMENTS (expected));
  for (i = 0; i < G_N_ELEMENTS (expected); i++)
    fail_unless_equals_uint64 (g_array_index (o.order, guint64, i),
        expected[i]);
  g_mutex_unlock (&o.lock);

  /* Stop pipelines */
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (pipelinesrc,
          GST_STATE_NULL));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (pipelinesink,
          GST_STATE_NULL));

  /* Cleanup */
  g_object_unref (pipelinesrc);
  g_object_unref (pipelinesink);
  g_array_free (o.order, TRUE);
  g_cond_clear (&o.cond);
  g_mutex_clear (&o.lock);
}

GST_END_TEST;

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("in_bounds_events");

  suite_add_tcase (suite, tc);
  tcase_add_test (tc, interpipe_in_bounds_events);

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
