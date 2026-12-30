/* GStreamer
 * Copyright (C) 2016 Michael Grüner <michael.gruner@ridgerun.com>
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
#include <gst/video/gstvideometa.h>
#include <gst/app/gstappsrc.h>
#include <gst/app/gstappsink.h>

/*
 * Given one sink pipeline and three src pipelines, 
 * buffer's metadata should match on all pipelines
 */
GST_START_TEST (interpipe_buffer_properties)
{
  GstPipeline *sink;
  GstPipeline *src1;
  GstPipeline *src2;
  GstPipeline *src3;
  GstElement *asrc;
  GstElement *asink1;
  GstElement *asink2;
  GstElement *asink3;
  GstBuffer *buffer;
  GstBuffer *outbuffer;
  GstSample *outsample;
  GError *error = NULL;
  GstVideoMeta *new_meta;

  /* Create one sink and three source pipelines */
  sink = GST_PIPELINE (gst_parse_launch ("appsrc name=asrc ! interpipesink "
          "name=sink async=true", &error));
  fail_if (error);

  asrc = gst_bin_get_by_name (GST_BIN (sink), "asrc");

  src1 = GST_PIPELINE (gst_parse_launch ("interpipesrc listen-to=sink ! "
          "appsink name=asink1 async=false", &error));
  fail_if (error);

  asink1 = gst_bin_get_by_name (GST_BIN (src1), "asink1");

  src2 = GST_PIPELINE (gst_parse_launch ("interpipesrc listen-to=sink ! "
          "appsink name=asink2 async=false", &error));
  fail_if (error);

  asink2 = gst_bin_get_by_name (GST_BIN (src2), "asink2");

  src3 = GST_PIPELINE (gst_parse_launch ("interpipesrc listen-to=sink ! "
          "appsink name=asink3 async=false", &error));
  fail_if (error);

  asink3 = gst_bin_get_by_name (GST_BIN (src3), "asink3");

  /* Play the pipelines */
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (sink), GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src1), GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src2), GST_STATE_PLAYING));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src3), GST_STATE_PLAYING));

  /* Create the buffer and insert a custom meta */
  buffer = gst_buffer_new ();
  gst_buffer_add_video_meta (buffer, GST_VIDEO_FRAME_FLAG_INTERLACED,
      GST_VIDEO_FORMAT_I420, 100, 100);

  /* Push the buffer to the appsrc and receive it in the appsinks */
  gst_app_src_push_buffer (GST_APP_SRC (asrc), buffer);

  /* Receive the buffer and get it's meta. If its not a videometa, 
     the getter will return NULL
   */
  outsample = gst_app_sink_pull_sample (GST_APP_SINK (asink1));
  outbuffer = gst_sample_get_buffer (outsample);
  new_meta = gst_buffer_get_video_meta (outbuffer);
  fail_if (!new_meta);
  gst_sample_unref (outsample);

  outsample = gst_app_sink_pull_sample (GST_APP_SINK (asink2));
  outbuffer = gst_sample_get_buffer (outsample);
  new_meta = gst_buffer_get_video_meta (outbuffer);
  fail_if (!new_meta);
  gst_sample_unref (outsample);

  outsample = gst_app_sink_pull_sample (GST_APP_SINK (asink3));
  outbuffer = gst_sample_get_buffer (outsample);
  new_meta = gst_buffer_get_video_meta (outbuffer);
  fail_if (!new_meta);
  gst_sample_unref (outsample);

  /* Stop pipelines */
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (sink), GST_STATE_NULL));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src1), GST_STATE_NULL));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src2), GST_STATE_NULL));
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (GST_ELEMENT (src3), GST_STATE_NULL));

  /* Cleanup */
  g_object_unref (asrc);
  g_object_unref (asink1);
  g_object_unref (asink2);
  g_object_unref (asink3);
  g_object_unref (sink);
  g_object_unref (src1);
  g_object_unref (src2);
  g_object_unref (src3);
}

GST_END_TEST;

/*
 * A LOCKABLE buffer (the Rockchip decoder's) reads as writable however many
 * hold it. Two listeners given the same frame must each be unable to change it
 * under the other.
 */
GST_START_TEST (interpipe_lockable_buffer_is_not_writable_when_shared)
{
  GstElement *sink, *src1, *src2, *asrc, *asink1, *asink2;
  GstSample *sample1, *sample2;
  GstBuffer *buffer, *out1, *out2;
  GstMemory *memory;
  GError *error = NULL;

  sink = gst_parse_launch ("appsrc name=asrc format=time ! interpipesink "
      "name=lockable_node sync=false async=false", &error);
  fail_if (error);
  src1 = gst_parse_launch ("interpipesrc listen-to=lockable_node ! "
      "appsink name=asink sync=false async=false", &error);
  fail_if (error);
  src2 = gst_parse_launch ("interpipesrc listen-to=lockable_node ! "
      "appsink name=asink sync=false async=false", &error);
  fail_if (error);
  asrc = gst_bin_get_by_name (GST_BIN (sink), "asrc");
  asink1 = gst_bin_get_by_name (GST_BIN (src1), "asink");
  asink2 = gst_bin_get_by_name (GST_BIN (src2), "asink");

  gst_element_set_state (sink, GST_STATE_PLAYING);
  gst_element_set_state (src1, GST_STATE_PLAYING);
  gst_element_set_state (src2, GST_STATE_PLAYING);

  buffer = gst_buffer_new_allocate (NULL, 16, NULL);
  gst_buffer_memset (buffer, 0, 0x40, 16);
  /* With no DTS the base source fills it in, on a copy if it has to. */
  GST_BUFFER_PTS (buffer) = GST_SECOND;
  GST_BUFFER_DTS (buffer) = GST_SECOND;
  GST_MINI_OBJECT_FLAG_SET (buffer, GST_MINI_OBJECT_FLAG_LOCKABLE);
  memory = gst_memory_ref (gst_buffer_peek_memory (buffer, 0));
  gst_app_src_push_buffer (GST_APP_SRC (asrc), buffer);

  sample1 = gst_app_sink_pull_sample (GST_APP_SINK (asink1));
  sample2 = gst_app_sink_pull_sample (GST_APP_SINK (asink2));
  fail_unless (sample1 && sample2);
  out1 = gst_buffer_ref (gst_sample_get_buffer (sample1));
  out2 = gst_buffer_ref (gst_sample_get_buffer (sample2));
  gst_sample_unref (sample1);
  gst_sample_unref (sample2);

  fail_unless_equals_uint64 (GST_BUFFER_PTS (out1), GST_SECOND);
  fail_unless_equals_uint64 (GST_BUFFER_PTS (out2), GST_SECOND);
  fail_unless (gst_buffer_memcmp (out1, 0, "\x40\x40\x40\x40", 4) == 0);

  /* What the listeners got is judged by its reference count like any other
   * buffer, and is still the producer's frame and not a copy of it. */
  fail_if (GST_MINI_OBJECT_FLAG_IS_SET (out1, GST_MINI_OBJECT_FLAG_LOCKABLE));
  fail_if (GST_MINI_OBJECT_FLAG_IS_SET (out2, GST_MINI_OBJECT_FLAG_LOCKABLE));
  fail_unless (gst_buffer_peek_memory (out1, 0) == memory);
  fail_unless (gst_buffer_peek_memory (out2, 0) == memory);

  gst_element_set_state (src1, GST_STATE_NULL);
  gst_element_set_state (src2, GST_STATE_NULL);
  gst_element_set_state (sink, GST_STATE_NULL);
  gst_object_unref (asrc);
  gst_object_unref (asink1);
  gst_object_unref (asink2);
  gst_object_unref (src1);
  gst_object_unref (src2);
  gst_object_unref (sink);

  /* Only now, with every sample gone: a sample is a parent of its buffer, and
   * two parents make any buffer read as not writable. */
  fail_if (out1 == out2 && gst_buffer_is_writable (out1));

  gst_buffer_unref (out1);
  gst_buffer_unref (out2);
  gst_memory_unref (memory);
}

GST_END_TEST;

#define LOCKABLE_PTS (1000 * GST_SECOND)

/* Send one LOCKABLE buffer through a node to a single listener in the given
 * mode, with the producer playing or staying paused, and check what the
 * listener got against the buffer the producer still holds. */
static void
check_lockable_single_listener (const gchar * stream_sync,
    GstState producer_state)
{
  GstElement *sink, *src, *asrc, *asink;
  GstSample *sample;
  GstBuffer *buffer, *out;
  GstMemory *memory;
  GError *error = NULL;
  gchar *desc;

  sink = gst_parse_launch ("appsrc name=asrc format=time ! interpipesink "
      "name=single_lockable_node sync=false", &error);
  fail_if (error);
  desc = g_strdup_printf ("interpipesrc listen-to=single_lockable_node "
      "stream-sync=%s format=time ! appsink name=asink sync=false "
      "async=false", stream_sync);
  src = gst_parse_launch (desc, &error);
  g_free (desc);
  fail_if (error);
  asrc = gst_bin_get_by_name (GST_BIN (sink), "asrc");
  asink = gst_bin_get_by_name (GST_BIN (src), "asink");

  /* The producer cannot finish its state change before it has a buffer. */
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (sink,
          producer_state));
  fail_if (GST_STATE_CHANGE_FAILURE == gst_element_set_state (src,
          GST_STATE_PLAYING));
  fail_unless_equals_int (gst_element_get_state (src, NULL, NULL,
          5 * GST_SECOND), GST_STATE_CHANGE_SUCCESS);

  buffer = gst_buffer_new_allocate (NULL, 16, NULL);
  gst_buffer_memset (buffer, 0, 0x40, 16);
  GST_BUFFER_PTS (buffer) = LOCKABLE_PTS;
  GST_BUFFER_DTS (buffer) = LOCKABLE_PTS;
  GST_MINI_OBJECT_FLAG_SET (buffer, GST_MINI_OBJECT_FLAG_LOCKABLE);
  memory = gst_memory_ref (gst_buffer_peek_memory (buffer, 0));
  /* The producer's own hold on its frame, as a decoder keeps one on a frame
   * it still uses as a reference. */
  gst_buffer_ref (buffer);
  fail_unless_equals_int (gst_app_src_push_buffer (GST_APP_SRC (asrc),
          buffer), GST_FLOW_OK);

  sample = gst_app_sink_try_pull_sample (GST_APP_SINK (asink), 10 * GST_SECOND);
  fail_unless (sample != NULL, "The listener did not get the buffer");
  out = gst_sample_get_buffer (sample);

  /* The listener has the producer's frame, in a buffer of its own that is
   * judged by its reference count. */
  fail_unless (out != buffer);
  fail_if (GST_MINI_OBJECT_FLAG_IS_SET (out, GST_MINI_OBJECT_FLAG_LOCKABLE));
  fail_unless (gst_buffer_peek_memory (out, 0) == memory);
  fail_unless (gst_buffer_memcmp (out, 0, "\x40\x40\x40\x40", 4) == 0);
  fail_unless (GST_BUFFER_PTS_IS_VALID (out));
  if (g_str_equal (stream_sync, "passthrough-ts")) {
    fail_unless_equals_uint64 (GST_BUFFER_PTS (out), LOCKABLE_PTS);
  } else {
    fail_if (GST_BUFFER_PTS (out) == LOCKABLE_PTS);
  }

  /* Whatever the listener did to its timestamps, the producer's buffer is as
   * the producer left it. */
  fail_unless (GST_MINI_OBJECT_FLAG_IS_SET (buffer,
          GST_MINI_OBJECT_FLAG_LOCKABLE));
  fail_unless_equals_uint64 (GST_BUFFER_PTS (buffer), LOCKABLE_PTS);
  fail_unless_equals_uint64 (GST_BUFFER_DTS (buffer), LOCKABLE_PTS);

  gst_sample_unref (sample);
  gst_element_set_state (src, GST_STATE_NULL);
  gst_element_set_state (sink, GST_STATE_NULL);
  gst_object_unref (asrc);
  gst_object_unref (asink);
  gst_object_unref (src);
  gst_object_unref (sink);
  gst_buffer_unref (buffer);
  gst_memory_unref (memory);
}

/*
 * A producer that stays paused hands its preroll buffer to the listeners. A
 * LOCKABLE one is made shareable on that path too.
 */
GST_START_TEST (interpipe_lockable_buffer_forwarded_at_preroll)
{
  check_lockable_single_listener ("passthrough-ts", GST_STATE_PAUSED);
}

GST_END_TEST;

/*
 * compensate-ts moves the timestamps into the listener's own time. With a
 * LOCKABLE buffer it must do so on the listener's buffer, not the producer's.
 */
GST_START_TEST (interpipe_lockable_buffer_compensate_ts)
{
  check_lockable_single_listener ("compensate-ts", GST_STATE_PLAYING);
}

GST_END_TEST;

/*
 * restart-ts replaces the timestamps. A single listener is the only holder
 * the node knows of, which is no reason to let it write into a LOCKABLE
 * buffer the producer still holds.
 */
GST_START_TEST (interpipe_lockable_buffer_restart_ts_single_listener)
{
  check_lockable_single_listener ("restart-ts", GST_STATE_PLAYING);
}

GST_END_TEST;

/*
 * A restart-ts listener replaces the timestamps of what it receives. The other
 * listeners of the node must still get the ones the producer set.
 */
GST_START_TEST (interpipe_restart_ts_leaves_other_listeners_timestamps)
{
  GstElement *sink, *restart, *passthrough, *asrc, *asink1, *asink2;
  GstSample *sample1, *sample2;
  GstBuffer *buffer;
  GError *error = NULL;

  sink = gst_parse_launch ("appsrc name=asrc format=time ! interpipesink "
      "name=restart_node sync=false async=false", &error);
  fail_if (error);
  restart = gst_parse_launch ("interpipesrc listen-to=restart_node "
      "stream-sync=restart-ts format=time ! "
      "appsink name=asink sync=false async=false", &error);
  fail_if (error);
  passthrough = gst_parse_launch ("interpipesrc listen-to=restart_node "
      "stream-sync=passthrough-ts format=time ! "
      "appsink name=asink sync=false async=false", &error);
  fail_if (error);
  asrc = gst_bin_get_by_name (GST_BIN (sink), "asrc");
  asink1 = gst_bin_get_by_name (GST_BIN (restart), "asink");
  asink2 = gst_bin_get_by_name (GST_BIN (passthrough), "asink");

  gst_element_set_state (sink, GST_STATE_PLAYING);
  gst_element_set_state (restart, GST_STATE_PLAYING);
  gst_element_set_state (passthrough, GST_STATE_PLAYING);
  fail_unless_equals_int (gst_element_get_state (restart, NULL, NULL,
          5 * GST_SECOND), GST_STATE_CHANGE_SUCCESS);

  buffer = gst_buffer_new_allocate (NULL, 16, NULL);
  GST_BUFFER_PTS (buffer) = 1000 * GST_SECOND;
  GST_BUFFER_DTS (buffer) = 1000 * GST_SECOND;
  gst_app_src_push_buffer (GST_APP_SRC (asrc), buffer);

  sample1 = gst_app_sink_pull_sample (GST_APP_SINK (asink1));
  sample2 = gst_app_sink_pull_sample (GST_APP_SINK (asink2));
  fail_unless (sample1 && sample2);
  fail_if (GST_BUFFER_PTS (gst_sample_get_buffer (sample1)) ==
      1000 * GST_SECOND);
  fail_unless_equals_uint64 (GST_BUFFER_PTS (gst_sample_get_buffer (sample2)),
      1000 * GST_SECOND);
  fail_unless_equals_uint64 (GST_BUFFER_DTS (gst_sample_get_buffer (sample2)),
      1000 * GST_SECOND);

  gst_sample_unref (sample1);
  gst_sample_unref (sample2);
  gst_element_set_state (restart, GST_STATE_NULL);
  gst_element_set_state (passthrough, GST_STATE_NULL);
  gst_element_set_state (sink, GST_STATE_NULL);
  gst_object_unref (asrc);
  gst_object_unref (asink1);
  gst_object_unref (asink2);
  gst_object_unref (restart);
  gst_object_unref (passthrough);
  gst_object_unref (sink);
}

GST_END_TEST;

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("buffer_properties");

  suite_add_tcase (suite, tc);
  tcase_add_test (tc, interpipe_buffer_properties);
  tcase_add_test (tc, interpipe_lockable_buffer_is_not_writable_when_shared);
  tcase_add_test (tc, interpipe_lockable_buffer_forwarded_at_preroll);
  tcase_add_test (tc, interpipe_lockable_buffer_compensate_ts);
  tcase_add_test (tc, interpipe_lockable_buffer_restart_ts_single_listener);
  tcase_add_test (tc, interpipe_restart_ts_leaves_other_listeners_timestamps);

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
