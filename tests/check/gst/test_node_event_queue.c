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
#include <gst/app/gstappsink.h>

/*
 * A node does not keep the events that pass through it.
 *
 * interpipesink is an appsink, which queues every serialized event it
 * receives until the application pulls it, or pulls the sample that follows
 * it. The node only ever pulls samples. A producer that has no data for a
 * while and says so with gap events therefore sends events with no sample
 * between them, and each one stayed in the queue until the next buffer came.
 */

#define FRAME_CAPS "video/x-raw,format=GRAY8,width=8,height=8,framerate=1/1"
#define OTHER_CAPS "video/x-raw,format=GRAY8,width=16,height=8,framerate=1/1"
#define N_EVENTS 100

#if GST_CHECK_VERSION (1, 20, 0)
/* How many objects the node holds for the application to pull. */
static guint
held_objects (GstElement * node)
{
  GstMiniObject *object;
  guint held = 0;

  while ((object = gst_app_sink_try_pull_object (GST_APP_SINK (node), 0))) {
    gst_mini_object_unref (object);
    held++;
  }
  return held;
}

GST_START_TEST (interpipe_node_releases_events_without_buffers)
{
  GstElement *node;
  GstHarness *h;
  guint i;

  node = gst_object_ref_sink (gst_element_factory_make ("interpipesink",
          "event_queue_node"));
  fail_unless (node != NULL);
  g_object_set (node, "sync", FALSE, NULL);
  h = gst_harness_new_with_element (node, "sink", NULL);
  gst_harness_set_src_caps_str (h, FRAME_CAPS);

  /* The events ahead of the first buffer: stream-start, caps, segment. */
  fail_unless_equals_int (held_objects (node), 0);

  fail_unless_equals_int (gst_harness_push (h, gst_harness_create_buffer (h,
              64)), GST_FLOW_OK);
  for (i = 0; i < N_EVENTS; i++)
    fail_unless (gst_harness_push_event (h, gst_event_new_gap (i * GST_SECOND,
                GST_SECOND)));

  fail_unless_equals_int (held_objects (node), 0);

  gst_harness_teardown (h);
  gst_object_unref (node);
}

GST_END_TEST;

static GstHarness *
node_new (const gchar * name, const gchar * caps, GstElement ** node)
{
  GstHarness *h;

  *node = gst_object_ref_sink (gst_element_factory_make ("interpipesink",
          name));
  fail_unless (*node != NULL);
  g_object_set (*node, "sync", FALSE, NULL);
  h = gst_harness_new_with_element (*node, "sink", NULL);
  gst_harness_set_src_caps_str (h, caps);
  return h;
}

static void
check_sample_caps (GstElement * asink, const gchar * caps_str)
{
  GstSample *sample;
  GstCaps *expected = gst_caps_from_string (caps_str);

  sample = gst_app_sink_try_pull_sample (GST_APP_SINK (asink), 10 * GST_SECOND);
  fail_unless (sample != NULL, "The listener did not get the buffer");
  fail_unless (gst_sample_get_caps (sample)
      && gst_caps_is_subset (gst_sample_get_caps (sample), expected),
      "Got caps %" GST_PTR_FORMAT, gst_sample_get_caps (sample));
  gst_caps_unref (expected);
  gst_sample_unref (sample);
}

/*
 * Taking a caps event out early must not lose it. appsink puts the caps on
 * the samples that follow once the event is taken out, and a listener that
 * comes over from another node gets its new caps from the first sample.
 */
GST_START_TEST (interpipe_node_sample_has_caps_of_earlier_event)
{
  GstElement *consumer, *isrc, *asink;
  GstElement *node, *other;
  GstHarness *h, *other_h;
  GError *error = NULL;

  consumer = gst_parse_launch ("interpipesrc name=isrc "
      "listen-to=event_first_node is-live=true format=time "
      "stream-sync=passthrough-ts allow-renegotiation=true ! "
      "appsink name=asink sync=false async=false", &error);
  fail_if (error, "%s", error ? error->message : "");
  isrc = gst_bin_get_by_name (GST_BIN (consumer), "isrc");
  asink = gst_bin_get_by_name (GST_BIN (consumer), "asink");
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (consumer,
          GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_get_state (consumer, NULL,
          NULL, GST_CLOCK_TIME_NONE));

  h = node_new ("event_first_node", FRAME_CAPS, &node);
  fail_unless_equals_int (gst_harness_push (h, gst_harness_create_buffer (h,
              64)), GST_FLOW_OK);
  check_sample_caps (asink, FRAME_CAPS);

  /* The other node has its caps, a gap event behind them and no buffer yet
   * when the listener comes over. */
  other_h = node_new ("event_other_node", OTHER_CAPS, &other);
  fail_unless (gst_harness_push_event (other_h, gst_event_new_gap (0,
              GST_SECOND)));
  g_object_set (isrc, "listen-to", "event_other_node", NULL);
  fail_unless_equals_int (gst_harness_push (other_h,
          gst_harness_create_buffer (other_h, 128)), GST_FLOW_OK);
  check_sample_caps (asink, OTHER_CAPS);

  gst_harness_teardown (h);
  gst_harness_teardown (other_h);
  gst_object_unref (node);
  gst_object_unref (other);
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (consumer,
          GST_STATE_NULL));
  gst_object_unref (isrc);
  gst_object_unref (asink);
  gst_object_unref (consumer);
}

GST_END_TEST;
#endif

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("node_event_queue");

  suite_add_tcase (suite, tc);
#if GST_CHECK_VERSION (1, 20, 0)
  tcase_add_test (tc, interpipe_node_releases_events_without_buffers);
  tcase_add_test (tc, interpipe_node_sample_has_caps_of_earlier_event);
#endif

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
