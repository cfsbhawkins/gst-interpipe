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

#ifdef __linux__
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <sched.h>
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
#define REPEATED 100
#define REPEATS 40
#define BLOCKING_QUEUE "block=true max-buffers=1 max-bytes=0 max-time=0"
#define BLOCKING_BYTES "block=true max-buffers=0 max-bytes=128 max-time=0"
#define LARGE_FRAME_SIZE 1024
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

#ifdef __linux__
/*
 * The order in which the two threads get to run decides which of the
 * element's rules a case exercises. With one processor the consumer runs as
 * soon as a push wakes it, and has the buffer before the push has returned;
 * with several it mostly has it after. The cases run both ways.
 *
 * A thread inherits the processors of the one that starts it, and the
 * consumer's streaming thread is started by a thread GLib keeps from an
 * earlier case when the cases do not run in a process each. So it sets its
 * own, from hold_probe.
 */
static cpu_set_t all_cpus;
static cpu_set_t one_cpu;
static gboolean have_cpus;
static gboolean on_one_cpu;

static void
find_cpus (void)
{
  gint cpu = 0;

  if (sched_getaffinity (0, sizeof (all_cpus), &all_cpus) != 0)
    return;

  while (cpu < CPU_SETSIZE && !CPU_ISSET (cpu, &all_cpus))
    cpu++;
  if (cpu == CPU_SETSIZE)
    return;

  CPU_ZERO (&one_cpu);
  CPU_SET (cpu, &one_cpu);
  have_cpus = TRUE;
}

/* For the calling thread. */
static void
use_cpus (void)
{
  if (have_cpus)
    sched_setaffinity (0, sizeof (cpu_set_t),
        on_one_cpu ? &one_cpu : &all_cpus);
}

static void
run_on_one_cpu (void)
{
  on_one_cpu = TRUE;
  use_cpus ();
}

static void
run_on_all_cpus (void)
{
  on_one_cpu = FALSE;
  use_cpus ();
}
#else
static void
use_cpus (void)
{
}
#endif

/* On the consumer's source pad: hold the streaming thread on frame HOLD_AT
 * until the test releases it. */
static GstPadProbeReturn
hold_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;
  gint64 deadline;

  use_cpus ();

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

static GstFlowReturn
push_frame_of_size (GstHarness * h, guint64 n, gsize size)
{
  GstBuffer *buffer = gst_harness_create_buffer (h, size);

  GST_BUFFER_PTS (buffer) = n * FRAME_DURATION;
  GST_BUFFER_DURATION (buffer) = FRAME_DURATION;
  GST_BUFFER_OFFSET (buffer) = n;
  GST_BUFFER_OFFSET_END (buffer) = n + 1;
  return gst_harness_push (h, buffer);
}

static void
push_frame (GstHarness * h, guint64 n)
{
  fail_unless_equals_int (push_frame_of_size (h, n, FRAME_SIZE), GST_FLOW_OK);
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

/* A playing consumer and its node, with nothing pushed yet. */
static void
fixture_start (Fixture * f, const gchar * node_name, const gchar * queue_limit)
{
  GstElement *element;
  GstPad *pad;
  GError *error = NULL;
  gchar *desc;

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
}

static void
fixture_setup (Fixture * f, const gchar * node_name, const gchar * queue_limit)
{
  guint64 n;

  fixture_start (f, node_name, queue_limit);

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

/* On the consumer's source pad: a consumer slower than its producer. */
static GstPadProbeReturn
slow_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  g_usleep (2000);
  return GST_PAD_PROBE_OK;
}

/* On the consumer's source pad: a consumer that takes its time over an event
 * the producer sent ahead of its first buffer, until the test lets it go.
 * The event goes out ahead of that buffer, which the element has taken by
 * then and the base class has not given a timestamp yet. */
static GstPadProbeReturn
slow_start_probe (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Order *o = user_data;
  GstEvent *event = GST_PAD_PROBE_INFO_EVENT (info);
  gint64 deadline;

  if (GST_EVENT_TYPE (event) != GST_EVENT_CUSTOM_DOWNSTREAM
      || !gst_event_has_name (event, "start"))
    return GST_PAD_PROBE_OK;

  deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
  g_mutex_lock (&o->lock);
  while (!o->released)
    if (!g_cond_wait_until (&o->cond, &o->lock, deadline))
      break;
  g_mutex_unlock (&o->lock);

  /* Time for the producer to be sending the buffer a third time. */
  g_usleep (10000);

  return GST_PAD_PROBE_REMOVE;
}

typedef struct
{
  const gchar *queue;
  gboolean slow_consumer;
  gboolean flush_first;
  gboolean untimed;
} Repeat;

static const Repeat repeats[] = {
  /* A queue of one that makes the producer wait. While it waits to queue the
   * buffer, the consumer takes the one queued before it, which is the same
   * buffer. */
  {BLOCKING_QUEUE, TRUE, FALSE, FALSE},
  /* A consumer that keeps up. On one processor it has each buffer before the
   * push has returned, and the buffer does not tell it which push that is. */
  {"", FALSE, FALSE, FALSE},
  /* The same once a flush has emptied the queue of that very buffer. */
  {"", FALSE, TRUE, FALSE},
  /* A buffer without timestamps, the first one the consumer gets. A live
   * source gives that one a timestamp and writes it to the buffer, which the
   * producer has sent again by then and goes on sending: the same buffer,
   * and not what it was a push ago. */
  {BLOCKING_QUEUE, TRUE, FALSE, TRUE},
};

/*
 * A producer that sends the same buffer again and again, as one repeating a
 * still frame does. Each event still goes between the two it was pushed
 * between.
 */
GST_START_TEST (interpipe_serial_events_same_buffer_repeated)
{
  const Repeat *repeat = &repeats[__i__];
  Fixture f;
  GstBuffer *buffer;
  GstPad *pad;
  guint i, n, frames = 0, markers = 0;

  if (repeat->untimed)
    fixture_start (&f, "repeat_node", repeat->queue);
  else
    fixture_setup (&f, "repeat_node", repeat->queue);

  buffer = gst_harness_create_buffer (f.h, FRAME_SIZE);
  if (!repeat->untimed)
    GST_BUFFER_PTS (buffer) = REPEATED * FRAME_DURATION;
  GST_BUFFER_DURATION (buffer) = FRAME_DURATION;
  GST_BUFFER_OFFSET (buffer) = REPEATED;
  GST_BUFFER_OFFSET_END (buffer) = REPEATED + 1;

  pad = gst_element_get_static_pad (f.isrc, "src");
  if (repeat->slow_consumer)
    gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, slow_probe, NULL, NULL);
  if (repeat->untimed) {
    gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_EVENT_DOWNSTREAM,
        slow_start_probe, f.o, NULL);
    fail_unless (gst_harness_push_event (f.h,
            gst_event_new_custom (GST_EVENT_CUSTOM_DOWNSTREAM,
                gst_structure_new_empty ("start"))));
  }
  gst_object_unref (pad);

  if (repeat->flush_first) {
    fail_unless_equals_int (gst_harness_push (f.h, gst_buffer_ref (buffer)),
        GST_FLOW_OK);
    fail_unless (gst_element_send_event (f.isrc, gst_event_new_flush_start ()));
    release_hold (f.o);
    fail_unless (gst_element_send_event (f.isrc,
            gst_event_new_flush_stop (TRUE)));
  } else if (!repeat->untimed) {
    release_hold (f.o);
  }

  for (n = 1; n <= REPEATS; n++) {
    fail_unless_equals_int (gst_harness_push (f.h, gst_buffer_ref (buffer)),
        GST_FLOW_OK);
    push_marker (f.h, n);
    /* The consumer has the first buffer and has not got past the event
     * ahead of it. Let it go once the buffer has been sent a second time. */
    if (repeat->untimed && n == 2)
      release_hold (f.o);
  }
  gst_buffer_unref (buffer);

  /* The last event is due ahead of this one. */
  push_frame_and_wait (f.h, f.isrc, f.o, REPEATED + 1);

  g_mutex_lock (&f.o->lock);
  for (i = 0; i < f.o->order->len; i++) {
    guint64 item = g_array_index (f.o->order, guint64, i);

    if (item == REPEATED) {
      frames++;
    } else if (item >= MARKER) {
      fail_unless (item - MARKER == frames, "The event pushed after %u "
          "frames came out after %u", (guint) (item - MARKER), frames);
      markers++;
    }
  }
  fail_unless_equals_int (frames, REPEATS);
  fail_unless_equals_int (markers, REPEATS);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;

/* A producer on a thread of its own, for pushes that wait for room: two
 * frames, or with large set a small one, a large one and two small ones,
 * each followed by an event. Once it is let go it lets the consumer's
 * streaming thread go too. */
typedef struct
{
  Fixture *f;
  gboolean large;
} Producer;

static gpointer
push_frames_that_wait (gpointer data)
{
  Producer *producer = data;
  Fixture *f = producer->f;
  guint64 n = HOLD_AT + 1;

  if (producer->large) {
    push_frame (f->h, n);
    push_marker (f->h, n++);
    fail_unless_equals_int (push_frame_of_size (f->h, n, LARGE_FRAME_SIZE),
        GST_FLOW_OK);
    push_marker (f->h, n++);
    push_frame (f->h, n);
    push_marker (f->h, n++);
    push_frame (f->h, n);
  } else {
    push_frame_of_size (f->h, n++, FRAME_SIZE);
    push_frame_of_size (f->h, n, FRAME_SIZE);
  }
  release_hold (f->o);

  return NULL;
}

/* Start that producer and give it time to fill the queue and to be waiting
 * with the frame after the given number of them. */
static GThread *
start_blocked_producer (Producer * producer, guint queued)
{
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
  GstAppSrc *appsrc = GST_APP_SRC (producer->f->isrc);
  GThread *thread;

  thread = g_thread_new ("producer", push_frames_that_wait, producer);
  while (gst_app_src_get_current_level_buffers (appsrc) < queued) {
    fail_unless (g_get_monotonic_time () < deadline,
        "The producer did not fill the queue");
    g_usleep (1000);
  }
  g_usleep (50 * 1000);

  return thread;
}

/*
 * A queue limited in bytes that holds a small frame and a large one is still
 * full once the small one is taken out. The producer waiting for room must
 * not keep the consumer from taking the large one too.
 */
GST_START_TEST (interpipe_blocked_producer_does_not_stall_the_consumer)
{
  Fixture f;
  Producer producer = { &f, TRUE };
  GThread *thread;
  guint64 n;

  fixture_setup (&f, "uneven_node", BLOCKING_BYTES);
  thread = start_blocked_producer (&producer, 2);

  release_hold (f.o);
  g_thread_join (thread);
  push_frame_and_wait (f.h, f.isrc, f.o, 20);

  g_mutex_lock (&f.o->lock);
  for (n = HOLD_AT + 1; n <= HOLD_AT + 3; n++)
    check_marker (f.o, n);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;

/*
 * A producer waiting for room in the queue holds on to the event sequence
 * while it waits. A flush lets it go, and events keep their place after it.
 */
GST_START_TEST (interpipe_blocked_producer_released_by_flush)
{
  Fixture f;
  Producer producer = { &f, FALSE };
  GThread *thread;

  fixture_setup (&f, "blocked_flush_node", BLOCKING_QUEUE);
  thread = start_blocked_producer (&producer, 1);

  fail_unless (gst_element_send_event (f.isrc, gst_event_new_flush_start ()));
  g_thread_join (thread);
  fail_unless (gst_element_send_event (f.isrc,
          gst_event_new_flush_stop (TRUE)));

  push_frame_and_wait (f.h, f.isrc, f.o, 20);
  push_marker (f.h, 20);
  push_frame_and_wait (f.h, f.isrc, f.o, 21);
  push_frame_and_wait (f.h, f.isrc, f.o, 22);

  g_mutex_lock (&f.o->lock);
  check_marker (f.o, 20);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;

/*
 * So does stopping the element, well before the held streaming thread gives
 * up waiting by itself.
 */
GST_START_TEST (interpipe_blocked_producer_released_by_stop)
{
  Fixture f;
  Producer producer = { &f, FALSE };
  GThread *thread;
  gint64 start;

  fixture_setup (&f, "blocked_stop_node", BLOCKING_QUEUE);
  thread = start_blocked_producer (&producer, 1);

  start = g_get_monotonic_time ();
  fail_if (GST_STATE_CHANGE_FAILURE ==
      gst_element_set_state (f.consumer, GST_STATE_NULL));
  g_thread_join (thread);
  fail_unless (g_get_monotonic_time () - start < 5 * G_TIME_SPAN_SECOND,
      "Stopping the element did not let the waiting producer go");

  fixture_teardown (&f);
}

GST_END_TEST;

static const gchar *signalling_queues[] = {
  "emit-signals=true max-buffers=1 max-bytes=0 max-time=0",
  "emit-signals=true max-buffers=1 max-bytes=0 max-time=0 block=true",
  "emit-signals=true max-buffers=1 max-bytes=0 max-time=0 "
      "leaky-type=downstream",
};

/* Runs on the producer's thread, inside its push. */
static void
flush_on_enough_data (GstElement * isrc, gpointer user_data)
{
  Fixture *f = user_data;

  g_signal_handlers_disconnect_by_func (isrc, flush_on_enough_data, f);
  fail_unless (gst_element_send_event (isrc, gst_event_new_flush_start ()));
  release_hold (f->o);
  fail_unless (gst_element_send_event (isrc, gst_event_new_flush_stop (TRUE)));
}

/*
 * An application can answer the queue's enough-data signal with a flush. That
 * flush comes from inside the push that found the queue full, and must not
 * wait for it.
 */
GST_START_TEST (interpipe_flush_from_inside_a_push)
{
  Fixture f;
  gchar *node_name;

  node_name = g_strdup_printf ("signalling_node_%d", __i__);
  fixture_setup (&f, node_name, signalling_queues[__i__]);
  g_free (node_name);

  /* An event before the frame whose push flushes, and one right behind it,
   * with no time for the consumer to catch up in between. */
  push_frame (f.h, HOLD_AT + 1);
  push_marker (f.h, HOLD_AT + 1);
  g_signal_connect (f.isrc, "enough-data", G_CALLBACK (flush_on_enough_data),
      &f);
  push_frame (f.h, HOLD_AT + 2);
  push_marker (f.h, HOLD_AT + 2);
  fail_unless_equals_int (g_signal_handler_find (f.isrc, G_SIGNAL_MATCH_DATA,
          0, 0, NULL, NULL, &f), 0);

  push_frame_and_wait (f.h, f.isrc, f.o, 20);
  push_marker (f.h, 20);
  push_frame_and_wait (f.h, f.isrc, f.o, 21);
  push_frame_and_wait (f.h, f.isrc, f.o, 22);

  g_mutex_lock (&f.o->lock);
  fail_unless (index_of (f.o->order, HOLD_AT + 1) < 0,
      "A frame queued before the flush came out after it");
  fail_unless (index_of (f.o->order, HOLD_AT + 2) >= 0,
      "The frame whose push flushed did not come out");
  check_marker (f.o, HOLD_AT + 1);
  check_marker (f.o, HOLD_AT + 2);
  check_marker (f.o, 20);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;
#endif

#if GST_CHECK_VERSION (1, 28, 0)
/* Runs on the producer's thread, inside its push, when the queue has dropped
 * the frame before: let the consumer go, and give it time to be waiting for
 * the frame being pushed. */
static void
on_dropped (GObject * object, GParamSpec * pspec, gpointer user_data)
{
  release_hold (user_data);
  g_usleep (20 * 1000);
}

/*
 * A leaky queue of one and a consumer that keeps up: it takes each frame the
 * moment it is queued, before the push has returned, and the first of them
 * right after the queue dropped one. Each event still goes between the two
 * frames it was pushed between.
 */
GST_START_TEST (interpipe_serial_events_leaky_queue_of_one)
{
  Fixture f;
  gulong id;
  guint n;

  fixture_setup (&f, "queue_of_one_node", "silent=false max-buffers=1 "
      "max-bytes=0 max-time=0 leaky-type=downstream");

  /* The event behind the frame that is dropped goes ahead of the next. */
  push_frame (f.h, HOLD_AT + 1);
  push_marker (f.h, HOLD_AT + 1);
  id = g_signal_connect (f.isrc, "notify::dropped", G_CALLBACK (on_dropped),
      f.o);
  push_frame (f.h, HOLD_AT + 2);
  g_signal_handler_disconnect (f.isrc, id);

  for (n = HOLD_AT + 3; n < HOLD_AT + 3 + REPEATS; n++) {
    push_marker (f.h, n - 1);
    push_frame_and_wait (f.h, f.isrc, f.o, n);
  }

  g_mutex_lock (&f.o->lock);
  fail_unless (f.o->released, "The queue dropped no frame");
  fail_unless (index_of (f.o->order, HOLD_AT + 1) < 0);
  for (n = HOLD_AT + 1; n < HOLD_AT + 2 + REPEATS; n++)
    check_marker (f.o, n);
  g_mutex_unlock (&f.o->lock);

  fixture_teardown (&f);
}

GST_END_TEST;
#endif

static void
add_cases (TCase * tc)
{
#if GST_CHECK_VERSION (1, 20, 0)
  tcase_add_loop_test (tc, interpipe_serial_events_leaky_queue, 0,
      G_N_ELEMENTS (queue_limits));
  tcase_add_test (tc, interpipe_serial_events_after_element_flush);
  tcase_add_loop_test (tc, interpipe_serial_events_same_buffer_repeated, 0,
      G_N_ELEMENTS (repeats));
  tcase_add_test (tc, interpipe_blocked_producer_does_not_stall_the_consumer);
  tcase_add_test (tc, interpipe_blocked_producer_released_by_flush);
  tcase_add_test (tc, interpipe_blocked_producer_released_by_stop);
  tcase_add_loop_test (tc, interpipe_flush_from_inside_a_push, 0,
      G_N_ELEMENTS (signalling_queues));
#endif
#if GST_CHECK_VERSION (1, 28, 0)
  tcase_add_test (tc, interpipe_serial_events_leaky_queue_of_one);
#endif
}

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("leaky_queue_events");

  suite_add_tcase (suite, tc);
  add_cases (tc);

#if defined (__linux__) && GST_CHECK_VERSION (1, 20, 0)
  find_cpus ();
  tc = tcase_create ("leaky_queue_events_one_cpu");
  suite_add_tcase (suite, tc);
  tcase_add_checked_fixture (tc, run_on_one_cpu, run_on_all_cpus);
  add_cases (tc);
#endif

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
