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
#include <gst/base/gstbasetransform.h>

/*
 * What crossing a node costs in memory: how often a frame is copied before an
 * element behind interpipesrc can write into it, and whether the producer's
 * buffer pool gets its buffers back.
 *
 * A listener's buffer shares the producer's memory, and GStreamer copies a
 * memory on a write map for as long as a second buffer holds it. So the cost
 * depends on who still holds the frame when the consumer gets to it, and
 * that is a matter of order. The test fixes the order: the producer is an
 * interpipesink driven by a GstHarness, so a frame has left the node's
 * streaming thread when the push returns, and each consumer's streaming
 * thread waits at a gate behind interpipesrc until the test lets one frame
 * through. Two orders are measured:
 *
 *  - prompt: every consumer finishes a frame before the producer pushes the
 *    next one. This is a consumer that keeps up with a live producer.
 *  - behind: a consumer gets a frame only after the producer has pushed the
 *    one after it. This is a consumer running at least one frame behind.
 *
 * Memory comes from an allocator that counts its allocations and its copies.
 * Set INTERPIPE_TEST_PRINT_COSTS to print the counts of every scenario.
 *
 * What is asserted are the limits the elements have to keep, not the exact
 * counts, which also depend on what the GStreamer base classes hold on to:
 * reading a frame never copies it, writing into it copies it at most once
 * per listener, a frame the node has moved on from is copied only for the
 * other listeners, every listener sees its own writes and nobody else's, and
 * a buffer pool keeps getting its buffers back.
 */

#define FRAMES 30
#define FRAME_SIZE 4096
#define FRAME_DURATION (GST_SECOND / 30)
#define FRAME_CAPS "video/x-raw,format=GRAY8,width=64,height=64,framerate=30/1"

/* ---- An allocator that counts ------------------------------------------ */

static gint allocations;
static gint copies;

typedef struct
{
  GstMemory mem;
  guint8 *data;
} CountedMemory;

typedef struct
{
  GstAllocator parent;
  GstMemoryCopyFunction default_copy;
} CountingAllocator;

typedef struct
{
  GstAllocatorClass parent_class;
} CountingAllocatorClass;

GType counting_allocator_get_type (void);
G_DEFINE_TYPE (CountingAllocator, counting_allocator, GST_TYPE_ALLOCATOR);

static GstMemory *
counting_allocator_alloc (GstAllocator * allocator, gsize size,
    GstAllocationParams * params)
{
  CountedMemory *mem = g_new0 (CountedMemory, 1);
  gsize maxsize = size + params->prefix + params->padding;

  mem->data = g_malloc0 (maxsize);
  gst_memory_init (GST_MEMORY_CAST (mem), params->flags, allocator, NULL,
      maxsize, params->align, params->prefix, size);
  g_atomic_int_inc (&allocations);

  return GST_MEMORY_CAST (mem);
}

static void
counting_allocator_free (GstAllocator * allocator, GstMemory * memory)
{
  CountedMemory *mem = (CountedMemory *) memory;

  /* A shared memory borrows its parent's data. */
  if (!memory->parent)
    g_free (mem->data);
  g_free (mem);
}

static gpointer
counting_allocator_map (GstMemory * memory, gsize maxsize, GstMapFlags flags)
{
  return ((CountedMemory *) memory)->data;
}

static void
counting_allocator_unmap (GstMemory * memory)
{
}

static GstMemory *
counting_allocator_share (GstMemory * memory, gssize offset, gssize size)
{
  CountedMemory *sub = g_new0 (CountedMemory, 1);
  GstMemory *parent = memory->parent ? memory->parent : memory;

  if (size == -1)
    size = memory->size - offset;

  sub->data = ((CountedMemory *) memory)->data;
  gst_memory_init (GST_MEMORY_CAST (sub), GST_MINI_OBJECT_FLAGS (parent) |
      GST_MINI_OBJECT_FLAG_LOCK_READONLY, memory->allocator, parent,
      memory->maxsize, memory->align, memory->offset + offset, size);

  return GST_MEMORY_CAST (sub);
}

static GstMemory *
counting_allocator_copy (GstMemory * memory, gssize offset, gssize size)
{
  CountingAllocator *self = (CountingAllocator *) memory->allocator;

  g_atomic_int_inc (&copies);
  return self->default_copy (memory, offset, size);
}

static void
counting_allocator_class_init (CountingAllocatorClass * klass)
{
  GstAllocatorClass *allocator_class = GST_ALLOCATOR_CLASS (klass);

  allocator_class->alloc = counting_allocator_alloc;
  allocator_class->free = counting_allocator_free;
}

static void
counting_allocator_init (CountingAllocator * self)
{
  GstAllocator *allocator = GST_ALLOCATOR_CAST (self);

  allocator->mem_type = "CountedMemory";
  allocator->mem_map = counting_allocator_map;
  allocator->mem_unmap = counting_allocator_unmap;
  allocator->mem_share = counting_allocator_share;
  /* The base class copies by allocating from this allocator and copying the
   * bytes over: keep that, and count it. */
  self->default_copy = allocator->mem_copy;
  allocator->mem_copy = counting_allocator_copy;
}

/* ---- An element that writes into every buffer in place ------------------ */

typedef struct
{
  GstBaseTransform parent;
} InPlaceWriter;

typedef struct
{
  GstBaseTransformClass parent_class;
} InPlaceWriterClass;

GType in_place_writer_get_type (void);
G_DEFINE_TYPE (InPlaceWriter, in_place_writer, GST_TYPE_BASE_TRANSFORM);

static GstStaticPadTemplate writer_sink_template =
GST_STATIC_PAD_TEMPLATE ("sink", GST_PAD_SINK, GST_PAD_ALWAYS,
    GST_STATIC_CAPS_ANY);
static GstStaticPadTemplate writer_src_template =
GST_STATIC_PAD_TEMPLATE ("src", GST_PAD_SRC, GST_PAD_ALWAYS,
    GST_STATIC_CAPS_ANY);

static GstFlowReturn
in_place_writer_transform_ip (GstBaseTransform * trans, GstBuffer * buffer)
{
  GstMapInfo info;

  if (!gst_buffer_map (buffer, &info, GST_MAP_READWRITE))
    return GST_FLOW_ERROR;
  /* Byte 0 is the frame number the producer wrote; byte 1 counts writers. */
  info.data[1]++;
  gst_buffer_unmap (buffer, &info);

  return GST_FLOW_OK;
}

static void
in_place_writer_class_init (InPlaceWriterClass * klass)
{
  GstElementClass *element_class = GST_ELEMENT_CLASS (klass);
  GstBaseTransformClass *transform_class = GST_BASE_TRANSFORM_CLASS (klass);

  gst_element_class_add_static_pad_template (element_class,
      &writer_sink_template);
  gst_element_class_add_static_pad_template (element_class,
      &writer_src_template);
  gst_element_class_set_static_metadata (element_class, "In-place writer",
      "Filter", "Writes into each buffer in place", "interpipe tests");
  transform_class->transform_ip = in_place_writer_transform_ip;
}

static void
in_place_writer_init (InPlaceWriter * self)
{
}

/* ---- A consumer pipeline with a gate behind interpipesrc ---------------- */

typedef struct
{
  GstElement *pipeline;
  GMutex lock;
  GCond cond;
  /* Frames the gate may let through, frames that came to it, and frames that
   * reached the sink. */
  guint allowed;
  guint arrived;
  guint passed;
  guint received;
  gboolean open;
  /* Whether every frame arrived with the bytes it has to have. */
  gboolean intact;
  guint8 writers;
} Consumer;

static GstPadProbeReturn
consumer_gate (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Consumer *consumer = user_data;

  g_mutex_lock (&consumer->lock);
  consumer->arrived++;
  g_cond_broadcast (&consumer->cond);
  while (!consumer->open && consumer->passed >= consumer->allowed)
    g_cond_wait (&consumer->cond, &consumer->lock);
  consumer->passed++;
  g_mutex_unlock (&consumer->lock);

  return GST_PAD_PROBE_OK;
}

static GstPadProbeReturn
consumer_arrival (GstPad * pad, GstPadProbeInfo * info, gpointer user_data)
{
  Consumer *consumer = user_data;
  GstBuffer *buffer = GST_PAD_PROBE_INFO_BUFFER (info);
  guint8 bytes[2];

  gst_buffer_extract (buffer, 0, bytes, sizeof (bytes));

  g_mutex_lock (&consumer->lock);
  /* The frames in order, each written to by this consumer only. */
  if (bytes[0] != (guint8) consumer->received || bytes[1] != consumer->writers)
    consumer->intact = FALSE;
  consumer->received++;
  g_cond_broadcast (&consumer->cond);
  g_mutex_unlock (&consumer->lock);

  return GST_PAD_PROBE_OK;
}

static Consumer *
consumer_new (const gchar * node, const gchar * stream_sync, gboolean writer)
{
  Consumer *consumer = g_new0 (Consumer, 1);
  GstElement *element;
  GstPad *pad;
  GError *error = NULL;
  gchar *desc;

  g_mutex_init (&consumer->lock);
  g_cond_init (&consumer->cond);
  consumer->intact = TRUE;
  consumer->writers = writer ? 1 : 0;

  desc = g_strdup_printf ("interpipesrc name=isrc listen-to=%s is-live=true "
      "format=time stream-sync=%s ! %s ! fakesink name=fsink sync=false "
      "async=false enable-last-sample=false", node, stream_sync,
      writer ? "inplacewriter" : "identity");
  consumer->pipeline = gst_parse_launch (desc, &error);
  g_free (desc);
  fail_if (error);

  element = gst_bin_get_by_name (GST_BIN (consumer->pipeline), "isrc");
  pad = gst_element_get_static_pad (element, "src");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, consumer_gate, consumer,
      NULL);
  gst_object_unref (pad);
  gst_object_unref (element);

  element = gst_bin_get_by_name (GST_BIN (consumer->pipeline), "fsink");
  pad = gst_element_get_static_pad (element, "sink");
  gst_pad_add_probe (pad, GST_PAD_PROBE_TYPE_BUFFER, consumer_arrival,
      consumer, NULL);
  gst_object_unref (pad);
  gst_object_unref (element);

  /* restart-ts and compensate-ts take buffers only once PLAYING. */
  fail_if (gst_element_set_state (consumer->pipeline, GST_STATE_PLAYING) ==
      GST_STATE_CHANGE_FAILURE);
  fail_if (gst_element_get_state (consumer->pipeline, NULL, NULL,
          10 * GST_SECOND) == GST_STATE_CHANGE_FAILURE);

  return consumer;
}

/* Let the consumer take frames up to the given count, and wait for them.
 *
 * A frame that reached the sink is not yet a frame the consumer has let go
 * of, and one it still holds can cost the next consumer a copy. When the
 * frame after these is already waiting in the consumer, wait for that one to
 * come to the gate too: the streaming thread brings it only once it is done
 * with the one before. */
static void
consumer_take (Consumer * consumer, guint count, gboolean next_is_queued)
{
  gint64 deadline = g_get_monotonic_time () + 10 * G_TIME_SPAN_SECOND;
  guint arrivals = next_is_queued ? count + 1 : count;

  g_mutex_lock (&consumer->lock);
  consumer->allowed = count;
  g_cond_broadcast (&consumer->cond);
  while (consumer->received < count || consumer->arrived < arrivals)
    fail_unless (g_cond_wait_until (&consumer->cond, &consumer->lock,
            deadline), "the consumer has %u of %u frames at its sink and "
        "%u of %u at its gate", consumer->received, count, consumer->arrived,
        arrivals);
  g_mutex_unlock (&consumer->lock);
}

static void
consumer_free (Consumer * consumer)
{
  g_mutex_lock (&consumer->lock);
  consumer->open = TRUE;
  g_cond_broadcast (&consumer->cond);
  g_mutex_unlock (&consumer->lock);

  gst_element_set_state (consumer->pipeline, GST_STATE_NULL);
  fail_unless (consumer->intact, "a frame arrived out of order or changed");
  gst_object_unref (consumer->pipeline);
  g_mutex_clear (&consumer->lock);
  g_cond_clear (&consumer->cond);
  g_free (consumer);
}

/* ---- The measurement ---------------------------------------------------- */

typedef struct
{
  guint listeners;
  const gchar *stream_sync;
  gboolean pooled;
  /* Consumers write into the frame, or only read it. */
  gboolean writer;
  /* Consumers run a frame behind the producer. */
  gboolean behind;
} Scenario;

typedef struct
{
  /* Whole-frame copies made anywhere, and memories allocated for the
   * producer: FRAMES when it allocates each frame itself, fewer when its pool
   * recycles. */
  gint copies;
  gint produced;
} Cost;

static void
measure (const Scenario * scenario, Cost * cost)
{
  static gint run;
  Consumer *consumers[2];
  GstAllocator *allocator;
  GstBufferPool *pool = NULL;
  GstElement *node;
  GstHarness *harness;
  GstClockTime base_time = 0;
  gchar *name;
  guint i, c;

  fail_unless (scenario->listeners <= G_N_ELEMENTS (consumers));

  allocator = g_object_new (counting_allocator_get_type (), NULL);
  gst_object_ref_sink (allocator);

  name = g_strdup_printf ("copies_node_%d", run++);
  node = gst_element_factory_make ("interpipesink", name);
  fail_unless (node != NULL);
  g_object_set (node, "sync", FALSE, "async", FALSE, NULL);
  harness = gst_harness_new_with_element (node, "sink", NULL);

  for (c = 0; c < scenario->listeners; c++) {
    consumers[c] = consumer_new (name, scenario->stream_sync, scenario->writer);
    base_time = MAX (base_time,
        gst_element_get_base_time (consumers[c]->pipeline));
  }
  /* compensate-ts moves a buffer by the difference between the two base
   * times, and drops one it would have to move before zero: run the node on
   * the consumers' time. */
  gst_element_set_base_time (node, base_time);

  gst_harness_set_src_caps_str (harness, FRAME_CAPS);

  if (scenario->pooled) {
    GstStructure *config;

    pool = gst_buffer_pool_new ();
    config = gst_buffer_pool_get_config (pool);
    gst_buffer_pool_config_set_params (config, NULL, FRAME_SIZE, 0, 0);
    gst_buffer_pool_config_set_allocator (config, allocator, NULL);
    fail_unless (gst_buffer_pool_set_config (pool, config));
    fail_unless (gst_buffer_pool_set_active (pool, TRUE));
  }

  g_atomic_int_set (&allocations, 0);
  g_atomic_int_set (&copies, 0);

  for (i = 0; i < FRAMES; i++) {
    GstBuffer *buffer;
    guint8 header[2] = { (guint8) i, 0 };

    if (pool) {
      fail_unless_equals_int (gst_buffer_pool_acquire_buffer (pool, &buffer,
              NULL), GST_FLOW_OK);
    } else {
      buffer = gst_buffer_new_allocate (allocator, FRAME_SIZE, NULL);
    }
    gst_buffer_fill (buffer, 0, header, sizeof (header));
    GST_BUFFER_PTS (buffer) = i * FRAME_DURATION;
    GST_BUFFER_DTS (buffer) = i * FRAME_DURATION;
    GST_BUFFER_DURATION (buffer) = FRAME_DURATION;

    /* Returns once the node's streaming thread is done with the frame. */
    fail_unless_equals_int (gst_harness_push (harness, buffer), GST_FLOW_OK);

    /* One consumer after the other, so that what the second one finds does
     * not depend on how far the first one got. */
    for (c = 0; c < scenario->listeners; c++)
      consumer_take (consumers[c], scenario->behind ? i : i + 1,
          scenario->behind);
  }
  for (c = 0; c < scenario->listeners; c++)
    consumer_take (consumers[c], FRAMES, FALSE);

  cost->copies = g_atomic_int_get (&copies);
  cost->produced = g_atomic_int_get (&allocations) - cost->copies;

  for (c = 0; c < scenario->listeners; c++)
    consumer_free (consumers[c]);
  gst_object_unref (node);
  gst_harness_teardown (harness);
  if (pool) {
    gst_buffer_pool_set_active (pool, FALSE);
    gst_object_unref (pool);
  }
  gst_object_unref (allocator);
  g_free (name);

  GST_INFO ("%u listener(s) %s %s %s %s: %d copies, %d produced in %d "
      "frames", scenario->listeners, scenario->stream_sync,
      scenario->pooled ? "pooled" : "unpooled",
      scenario->writer ? "writer" : "reader",
      scenario->behind ? "behind" : "prompt",
      cost->copies, cost->produced, FRAMES);
  if (g_getenv ("INTERPIPE_TEST_PRINT_COSTS"))
    g_print ("%u\t%s\t%s\t%s\t%s\t%d\t%d\n", scenario->listeners,
        scenario->stream_sync, scenario->pooled ? "pooled" : "unpooled",
        scenario->writer ? "writer" : "reader",
        scenario->behind ? "behind" : "prompt", cost->copies, cost->produced);
}

static const gchar *stream_syncs[] = {
  "restart-ts", "passthrough-ts", "compensate-ts"
};

/* The most whole-frame copies a scenario may make. */
static gint
copies_allowed (const Scenario * scenario)
{
  gboolean passthrough = g_str_equal (scenario->stream_sync, "passthrough-ts");

  /* Reading a frame never takes a copy, however many hold it. */
  if (!scenario->writer)
    return 0;

  /* A consumer that keeps up writes while the node still holds the frame it
   * forwarded, so every listener copies it once.
   *
   * So does every listener that re-stamps a pooled frame: the re-stamped
   * buffer is a copy that shares the pool buffer's memory, and GStreamer
   * keeps a pool buffer alive for as long as such a copy is. */
  if (!scenario->behind || (scenario->pooled && !passthrough))
    return scenario->listeners * FRAMES;

  /* Otherwise the node has moved on and only the listeners hold the frame:
   * all but the last one to write copy it. Allow two frames more, the first
   * one, which the base source flags DISCONT on a copy, and the last one,
   * which the node has not moved on from. */
  return (scenario->listeners - 1) * FRAMES + 2;
}

/* Whether a pool gets back a buffer that a listener made a copy of.
 *
 * Before GStreamer 1.24 a buffer let go of its metas before its memory. A
 * pool buffer then came back while the last copy of it still held its
 * memory, and the pool threw it away as not writable. That happens there
 * whenever a re-stamped copy is the last thing to hold a frame: always with
 * a listener that runs behind, and now and then with one that keeps up. The
 * pool check is left out for every pooled case there, those that copy
 * nothing included. */
static gboolean
pool_recycles_copied_buffers (void)
{
  guint major, minor, micro, nano;

  gst_version (&major, &minor, &micro, &nano);

  return major > 1 || (major == 1 && minor >= 24);
}

static void
check_scenario (const Scenario * scenario)
{
  Cost cost;

  measure (scenario, &cost);

  fail_unless (cost.copies <= copies_allowed (scenario),
      "%u listener(s), %s, %s, %s, %s: %d copies in %d frames, at most %d "
      "expected", scenario->listeners, scenario->stream_sync,
      scenario->pooled ? "pooled" : "unpooled",
      scenario->writer ? "writer" : "reader",
      scenario->behind ? "behind" : "prompt", cost.copies, FRAMES,
      copies_allowed (scenario));

  /* A pool that got none of its buffers back would allocate one per frame. */
  if (!scenario->pooled) {
    fail_unless_equals_int (cost.produced, FRAMES);
  } else if (pool_recycles_copied_buffers ()) {
    fail_unless (cost.produced <= 4, "the pool allocated %d buffers for %d "
        "frames", cost.produced, FRAMES);
  }
}

static void
check_scenarios (guint listeners, gboolean writer)
{
  guint sync, pooled, behind;

  for (sync = 0; sync < G_N_ELEMENTS (stream_syncs); sync++)
    for (pooled = 0; pooled <= 1; pooled++)
      for (behind = 0; behind <= 1; behind++) {
        Scenario scenario = { listeners, stream_syncs[sync], pooled, writer,
          behind
        };

        check_scenario (&scenario);
      }
}

GST_START_TEST (interpipe_buffer_copies_one_reader)
{
  check_scenarios (1, FALSE);
}

GST_END_TEST;

GST_START_TEST (interpipe_buffer_copies_two_readers)
{
  check_scenarios (2, FALSE);
}

GST_END_TEST;

GST_START_TEST (interpipe_buffer_copies_one_writer)
{
  check_scenarios (1, TRUE);
}

GST_END_TEST;

GST_START_TEST (interpipe_buffer_copies_two_writers)
{
  check_scenarios (2, TRUE);
}

GST_END_TEST;

static Suite *
gst_interpipe_suite (void)
{
  Suite *suite = suite_create ("Interpipe");
  TCase *tc = tcase_create ("buffer_copies");

  gst_element_register (NULL, "inplacewriter", GST_RANK_NONE,
      in_place_writer_get_type ());

  suite_add_tcase (suite, tc);
  tcase_add_test (tc, interpipe_buffer_copies_one_reader);
  tcase_add_test (tc, interpipe_buffer_copies_two_readers);
  tcase_add_test (tc, interpipe_buffer_copies_one_writer);
  tcase_add_test (tc, interpipe_buffer_copies_two_writers);

  return suite;
}

GST_CHECK_MAIN (gst_interpipe);
