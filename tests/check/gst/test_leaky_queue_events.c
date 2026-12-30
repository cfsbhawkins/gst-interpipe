/* GStreamer
 * Copyright (C) 2026 Brian Hawkins <brian@prodjekt.co>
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
#include <gst/check/gstharness.h>
#include <gst/app/gstappsrc.h>

/*
 * Serialized events keep their place between buffers when buffers leave
 * interpipesrc's queue without being pushed downstream.
 *
 * interpipesrc is an appsrc, and inherits its queue limits (max-buffers,
 * max-bytes, max-time) and leaky-type. With a leaky type set, a full queue
 * drops a buffer, the incoming one or the oldest one, and a flush sent to the
 * element drops all of them. interpipesrc places an event by counting the
 * buffers around it, so every buffer that disappears has to be counted too:
 * otherwise an event is sent that many buffers late, and every later event
 * with it.
 *
 * The producer is an interpipesink driven by a GstHarness, so the test thread
 * pushes buffers and events in an exact order. The consumer's streaming
 * thread is held on one frame while the producer pushes more frames than the
 * queue takes, with marker events between them. Whatever frames survive, each
 * marker has to come out after every earlier frame and before every later
 * one, and none may be left waiting once later frames have passed.
 */

#define HOLD_AT 2
#define LAST_STALLED 12
#define QUEUE_FRAMES 3
#define FRAME_SIZE 64
#define FRAME_DURATION GST_SECOND
#define FRAME_CAPS "video/x-raw,format=GRAY8,width=8,height=8,framerate=1/1"

/* Queue levels and leaky types came with GStreamer 1.20. */
#if GST_CHECK_VERSION (1, 20, 0)

/* What reached the consumer's sink, in order: a frame's number, or a marker
 * (MARKER + the number of the frame it was pushed after). */
#define MARKER 1000000

typedef struct
{
  GMutex lock;
  GCond cond;
  GArray *order;
  gboolean holding;
  gboolean released;
} Order;

static Order *
order_new (void)
{
  Order *o = g_new0 (Order, 1);

  g_mutex_init (&o->lock);
  g_cond_init (&o->cond);
  o->order = g_array_new (FALSE, FALSE, sizeof (guint64));
  return o;
}

static void
order_free (Order * o)
{
  g_array_free (o->order, TRUE);
  g_cond_clear (&o->cond);
  g_mutex_clear (&o->lock);
  g_free (o);
}

/* On the consumer's source pad: hold the streaming thread on frame HOLD_AT
 * until the test releases it. */
static GstPadProbeReturn
hold_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;
  gint64 deadline;

  if (GST_BUFFER_OFFSET (GST_PAD_PROBE_INFO_BUFFER (info)) != HOLD_AT)
    return GST_PAD_PROBE_OK;

  deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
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
    guint after;

    if (GST_EVENT_TYPE (event) != GST_EVENT_CUSTOM_DOWNSTREAM
        || !gst_event_has_name (event, "marker"))
      return GST_PAD_PROBE_OK;
    gst_structure_get_uint (gst_event_get_structure (event), "after", &after);
    item = MARKER + after;
  }

  g_mutex_lock (&o->lock);
  g_array_append_val (o->order, item);
  g_cond_broadcast (&o->cond);
  g_mutex_unlock (&o->lock);

  return GST_PAD_PROBE_OK;
}

static gint
index_of (GArray * array, guint64 item)
{
  guint i;

  for (i = 0; i < array->len; i++)
    if (g_array_index (array, guint64, i) == item)
      return i;
  return -1;
}

static void
push_frame (GstHarness * h, guint64 n)
{
  GstBuffer *buffer = gst_harness_create_buffer (h, FRAME_SIZE);

  GST_BUFFER_PTS (buffer) = n * FRAME_DURATION;
  GST_BUFFER_DURATION (buffer) = FRAME_DURATION;
  GST_BUFFER_OFFSET (buffer) = n;
  GST_BUFFER_OFFSET_END (buffer) = n + 1;
  fail_unless_equals_int (gst_harness_push (h, buffer), GST_FLOW_OK);
}

/* A serialized event that says which frame it follows. */
static void
push_marker (GstHarness * h, guint after)
{
  fail_unless (gst_harness_push_event (h,
          gst_event_new_custom (GST_EVENT_CUSTOM_DOWNSTREAM,
              gst_structure_new ("marker", "after", G_TYPE_UINT, after,
                  NULL))));
}

static void
wait_for_hold (Order * o)
{
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;

  g_mutex_lock (&o->lock);
  while (!o->holding)
    if (!g_cond_wait_until (&o->cond, &o->lock, deadline))
      break;
  fail_unless (o->holding, "The consumer never reached frame %d", HOLD_AT);
  g_mutex_unlock (&o->lock);
}

static void
release_hold (Order * o)
{
  g_mutex_lock (&o->lock);
  o->released = TRUE;
  g_cond_broadcast (&o->cond);
  g_mutex_unlock (&o->lock);
}

/* Push a frame once the consumer has emptied its queue, so that it is
 * neither dropped nor drops another, and wait for it downstream. */
static void
push_frame_and_wait (GstHarness * h, GstElement * isrc, Order * o, guint64 n)
{
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;

  while (gst_app_src_get_current_level_buffers (GST_APP_SRC (isrc)) > 0) {
    fail_unless (g_get_monotonic_time () < deadline,
        "The consumer did not empty its queue");
    g_usleep (1000);
  }

  push_frame (h, n);

  g_mutex_lock (&o->lock);
  while (index_of (o->order, n) < 0)
    if (!g_cond_wait_until (&o->cond, &o->lock, deadline))
      break;
  fail_unless (index_of (o->order, n) >= 0, "Frame %" G_GUINT64_FORMAT
      " did not reach the consumer's sink", n);
  g_mutex_unlock (&o->lock);
}

/* The marker pushed after the given frame came out after every frame up to
 * that one and before every later one. */
static void
check_marker (Order * o, guint after)
{
  gint position = index_of (o->order, MARKER + after);
  guint i;

  fail_unless (position >= 0, "The event pushed after frame %u never came "
      "out", after);

  for (i = 0; i < o->order->len; i++) {
    guint64 item = g_array_index (o->order, guint64, i);

    if (item >= MARKER)
      continue;
    if (item <= after)
      fail_unless (i < position, "The event pushed after frame %u came out "
          "before frame %" G_GUINT64_FORMAT, after, item);
    else
      fail_unless (i > position, "The event pushed after frame %u came out "
          "after frame %" G_GUINT64_FORMAT, after, item);
  }
}

typedef struct
{
  GstElement *consumer;
  GstElement *isrc;
  GstElement *node;
  GstHarness *h;
  Order *o;
} Fixture;

static void
fixture_setup (Fixture * f, const gchar * node_name, const gchar * queue_limit)
{
  GstElement *element;
  GstPad *pad;
  GError *error = NULL;
  gchar *desc;
  guint64 n;

  f->o = order_new ();

  desc = g_strdup_printf ("interpipesrc name=isrc listen-to=%s is-live=true "
      "format=time stream-sync=passthrough-ts %s ! fakesink name=fsink "
      "sync=false async=false", node_name, queue_limit);
  f->consumer = gst_parse_launch (desc, &error);
  g_free (desc);
  fail_if (error, "%s", error ? error->message : "");

  f->isrc = gst_bin_get_by_name (GST_BIN (f->consumer), "isrc");
  pad = gst_element_get_static_pad (f->isrc, "src");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, hold_probe, f->o, NULL);
  gst_object_unref (pad);
  element = gst_bin_get_by_name (GST_BIN (f->consumer), "fsink");
  pad = gst_element_get_static_pad (element, "sink");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER |
      GST_PAD_PROBE_TYPE_EVENT_DOWNSTREAM, record_probe, f->o, NULL);
  gst_object_unref (pad);
  gst_object_unref (element);

  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (f->consumer, GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_get_state (f->consumer,
          NULL, NULL, GST_CLOCK_TIME_NONE));

  f->node = gst_object_ref_sink (gst_element_factory_make ("interpipesink",
          node_name));
  fail_unless (f->node != NULL);
  g_object_set (f->node, "sync", FALSE, NULL);
  f->h = gst_harness_new_with_element (f->node, "sink", NULL);
  gst_harness_set_src_caps_str (f->h, FRAME_CAPS);

  /* The consumer's streaming thread stops on frame HOLD_AT, which it has
   * taken out of the queue. What follows stays queued. */
  for (n = 0; n <= HOLD_AT; n++)
    push_frame (f->h, n);
  wait_for_hold (f->o);
}

static void
fixture_teardown (Fixture * f)
{
  gst_harness_teardown (f->h);
  gst_object_unref (f->node);
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (f->consumer, GST_STATE_NULL));
  gst_object_unref (f->isrc);
  gst_object_unref (f->consumer);
  order_free (f->o);
}

static const gchar *queue_limits[] = {
  "max-buffers=3 max-bytes=0 max-time=0 leaky-type=downstream",
  "max-buffers=3 max-bytes=0 max-time=0 leaky-type=upstream",
  "max-buffers=0 max-bytes=192 max-time=0 leaky-type=downstream",
  "max-buffers=0 max-bytes=192 max-time=0 leaky-type=upstream",
  "max-buffers=0 max-bytes=0 max-time=3000000000 leaky-type=downstream",
  "max-buffers=0 max-bytes=0 max-time=3000000000 leaky-type=upstream",
};

/*
 * With the consumer stalled, the producer pushes ten frames into a queue that
 * takes about three, and an event after every third one.
 */
GST_START_TEST (interpipe_serial_events_leaky_queue)
{
  static const guint markers[] = { 4, 7, 10, LAST_STALLED };
  Fixture f;
  gchar *node_name;
  guint64 n;
  guint i, m, stalled = 0;

  node_name = g_strdup_printf ("leaky_node_%d", __i__);
  fixture_setup (&f, node_name, queue_limits[__i__]);
  g_free (node_name);

  for (n = HOLD_AT + 1, m = 0; n <= LAST_STALLED; n++) {
    push_frame (f.h, n);
    if (m < G_N_ELEMENTS (markers) && markers[m] == n)
      push_marker (f.h, markers[m++]);
  }

  release_hold (f.o);

  /* Two more frames. The event pushed after the last stalled frame is due
   * ahead of the first of them, so by now none may be left waiting. */
  push_frame_and_wait (f.h, f.isrc, f.o, LAST_STALLED + 1);
  push_frame_and_wait (f.h, f.isrc, f.o, LAST_STALLED + 2);

  g_mutex_lock (&f.o->lock);
  for (i = 0; i < f.o->order->len; i++) {
    guint64 item = g_array_index (f.o->order, guint64, i);

    if (item > HOLD_AT && item <= LAST_STALLED)
      stalled++;
  }
  /* The queue has to have dropped frames, or this tests nothing. */
  fail_unless (stalled > 0 && stalled <= QUEUE_FRAMES + 1, "%u of the %d "
      "frames pushed at the stalled consumer came out, expected about %d",
      stalled, LAST_STALLED - HOLD_AT, QUEUE_FRAMES);

  for (m = 0; m < G_N_ELEMENTS (markers); m++)
    check_marker (f.o, markers[m]);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;

/*
 * A flush sent to the element empties its queue. An event pushed after that
 * still goes between the frames around it.
 */
GST_START_TEST (interpipe_serial_events_after_element_flush)
{
  Fixture f;
  guint64 n;

  fixture_setup (&f, "flushed_node", "");

  for (n = HOLD_AT + 1; n <= HOLD_AT + 4; n++)
    push_frame (f.h, n);

  fail_unless (gst_element_send_event (f.isrc, gst_event_new_flush_start ()));
  release_hold (f.o);
  fail_unless (gst_element_send_event (f.isrc,
          gst_event_new_flush_stop (TRUE)));

  push_frame_and_wait (f.h, f.isrc, f.o, 20);
  push_marker (f.h, 20);
  push_frame_and_wait (f.h, f.isrc, f.o, 21);
  push_frame_and_wait (f.h, f.isrc, f.o, 22);

  g_mutex_lock (&f.o->lock);
  fail_unless (index_of (f.o->order, HOLD_AT + 4) < 0,
      "A frame queued before the flush came out after it");
  check_marker (f.o, 20);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;
#endif

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("leaky_queue_events");

  suite_add_tcase (suite, tc);
#if GST_CHECK_VERSION (1, 20, 0)
  tcase_add_loop_test (tc, interpipe_serial_events_leaky_queue, 0,
      G_N_ELEMENTS (queue_limits));
  tcase_add_test (tc, interpipe_serial_events_after_element_flush);
#endif

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
