#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#


# DEPENDENCIES:  unittest2,mock

from mock import Mock, patch
import sys
import threading
sys.modules['prometheus_client'] = Mock()
sys.modules['bookkeeper'] = Mock()
sys.modules['bookkeeper.types'] = Mock()
sys.modules['bookkeeper.common'] = Mock()
sys.modules['bookkeeper.common.exceptions'] = Mock()
sys.modules['bookkeeper.proto'] = Mock()
sys.modules['bookkeeper.proto.stream_pb2'] = Mock()

from contextimpl import ContextImpl
from python_instance import PythonInstance, InstanceConfig, InternalQuitMessage
from pulsar import Message

import Function_pb2
import log
import os
import pulsar
import unittest
import util

class TestContextImpl(unittest.TestCase):

  def Any(cls):
    class Any(cls):
      def __eq__(self, other):
        return True
    return Any()

  def setUp(self):
    if not hasattr(sys.stdout, 'logger'):
      log.init_logger("INFO", "foo", os.environ.get("PULSAR_HOME") + "/conf/functions-logging/console_logging_config.ini")

  def test_context_publish(self):
    instance_id = 'test_instance_id'
    function_id = 'test_function_id'
    function_version = 'test_function_version'
    function_details = Function_pb2.FunctionDetails()
    max_buffered_tuples = 100
    instance_config = InstanceConfig(instance_id, function_id, function_version, function_details, max_buffered_tuples)
    logger = log.Log
    pulsar_client = Mock()
    producer = Mock()
    producer.send_async = Mock(return_value=None)
    pulsar_client.create_producer = Mock(return_value=producer)
    user_code = __file__
    consumers = None
    context_impl = ContextImpl(instance_config, logger, pulsar_client, user_code, consumers, None, None, None, None)

    msg = Message()
    msg.message_id = Mock(return_value="test_message_id")
    msg.partition_key = Mock(return_value="test_key")
    context_impl.set_current_message_context(msg, "test_topic_name")

    context_impl.publish("test_topic_name", "test_message")

    args, kwargs = producer.send_async.call_args
    self.assertEqual(args[0].decode("utf-8"), "test_message")
    self.assertEqual(args[1].args[1], "test_topic_name")
    self.assertEqual(args[1].args[2], "test_message_id")

  def test_context_ack_partitionedtopic(self):
    instance_id = 'test_instance_id'
    function_id = 'test_function_id'
    function_version = 'test_function_version'
    function_details = Function_pb2.FunctionDetails()
    max_buffered_tuples = 100
    instance_config = InstanceConfig(instance_id, function_id, function_version, function_details, max_buffered_tuples)
    logger = log.Log
    pulsar_client = Mock()
    user_code = __file__
    consumer = Mock()
    consumer.acknowledge = Mock(return_value=None)
    consumers = {"mytopic" : consumer}
    context_impl = ContextImpl(instance_config, logger, pulsar_client, user_code, consumers, None, None, None, None)
    context_impl.ack("test_message_id", "mytopic-partition-3")

    args, kwargs = consumer.acknowledge.call_args
    self.assertEqual(args[0], "test_message_id")

  def _create_context_impl_for_metrics(self):
    function_details = Function_pb2.FunctionDetails()
    instance_config = InstanceConfig('test_instance_id', 'test_function_id', 'test_function_version',
                                     function_details, 100)
    context_impl = ContextImpl(instance_config, log.Log, Mock(), __file__, None, None, [], None, None)
    context_impl.user_metrics_summary = Mock()
    return context_impl

  def test_get_metrics_concurrent_with_record_metric(self):
    context_impl = self._create_context_impl_for_metrics()
    blocked = threading.Event()
    release = threading.Event()
    added = threading.Event()

    class SignalingDict(dict):
      def __setitem__(self, key, value):
        super().__setitem__(key, value)
        if key == "second":
          added.set()

    context_impl.user_metrics_map = SignalingDict()
    first_metric = Mock()
    first_metric._count.get.return_value = 1.0

    def blocking_sum_get():
      blocked.set()
      release.wait(5)
      return 1.0

    first_metric._sum.get.side_effect = blocking_sum_get
    second_metric = Mock()
    second_metric._count.get.return_value = 1.0
    second_metric._sum.get.return_value = 2.0
    context_impl.user_metrics_summary.labels.side_effect = (
        lambda *labels: first_metric if labels[-1] == "first" else second_metric)
    context_impl.record_metric("first", 1.0)

    result = {}
    errors = []

    def read_metrics():
      try:
        result["metrics"] = context_impl.get_metrics()
      except BaseException as e:
        errors.append(e)

    reader = threading.Thread(target=read_metrics)
    reader.start()
    self.assertTrue(blocked.wait(5))
    writer = threading.Thread(target=context_impl.record_metric, args=("second", 2.0))
    writer.start()
    added.wait(0.5)
    release.set()
    reader.join(5)
    writer.join(5)
    self.assertFalse(reader.is_alive())
    self.assertFalse(writer.is_alive())
    self.assertEqual(errors, [])
    self.assertEqual(result["metrics"], {
        "user_metric_first_sum": 1.0,
        "user_metric_first_count": 1.0,
    })

  def test_reset_metrics_concurrent_with_record_metric(self):
    context_impl = self._create_context_impl_for_metrics()
    blocked = threading.Event()
    release = threading.Event()
    added = threading.Event()

    class SignalingDict(dict):
      def __setitem__(self, key, value):
        super().__setitem__(key, value)
        if key == "second":
          added.set()

    context_impl.user_metrics_map = SignalingDict()
    first_metric = Mock()
    first_metric._sum.set.side_effect = lambda value: (blocked.set(), release.wait(5))
    context_impl.user_metrics_summary.labels.return_value = first_metric
    context_impl.record_metric("first", 1.0)

    errors = []

    def reset_metrics():
      try:
        context_impl.reset_metrics()
      except BaseException as e:
        errors.append(e)

    reader = threading.Thread(target=reset_metrics)
    reader.start()
    self.assertTrue(blocked.wait(5))
    writer = threading.Thread(target=context_impl.record_metric, args=("second", 2.0))
    writer.start()
    added.wait(0.5)
    release.set()
    reader.join(5)
    writer.join(5)
    self.assertFalse(reader.is_alive())
    self.assertFalse(writer.is_alive())
    self.assertEqual(errors, [])

class TestPropertiesForwarding(unittest.TestCase):

  def _setup_mock_instance(self, forward_property):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    function_details.sink.forwardSourceMessageProperty = forward_property
    
    mock_pulsar_client = Mock()
    mock_producer = Mock()
    mock_pulsar_client.create_producer.return_value = mock_producer
    
    instance = PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30, 'user_code', mock_pulsar_client, Mock(), 'test_cluster', 'test_url', None)
    instance.producer = mock_producer
    instance.contextimpl = Mock()
    instance.contextimpl.get_message_partition_index.return_value = None
    instance.output_schema = "DEFAULT_SCHEMA"
    instance.output_serde = Mock()
    instance.output_serde.serialize.return_value = b'serialized_output'
    instance.effectively_once = False
    
    return instance, mock_producer

  @patch('python_instance.os.kill')
  def test_effectively_once_publish_failure(self, kill):
    instance, producer = self._setup_mock_instance(False)
    instance.effectively_once = True
    instance.contextimpl.get_message_partition_index.return_value = -1
    instance.contextimpl.get_message_sequence_id.return_value = 7
    instance.function_class = Mock()
    instance.function_class.process.side_effect = ["result", None]
    first, second = Mock(), Mock()
    first.message.message_id().serialize.return_value = b'id'
    instance.queue = Mock()
    instance.queue.get.side_effect = [first, second, InternalQuitMessage(True)]
    producer.send.side_effect = RuntimeError("publish failed")
    instance.actual_execution()
    kill.assert_called_once()
    first.consumer.acknowledge_cumulative.assert_not_called()
    second.consumer.acknowledge_cumulative.assert_not_called()

    # Replay uses the original sequence id. A filtered input can now advance the cursor.
    producer.send.side_effect = None
    instance.process_result("result", first)
    instance.process_result(None, second)
    self.assertEqual([call[1]['sequence_id'] for call in producer.send.call_args_list], [7, 7])
    first.consumer.acknowledge_cumulative.assert_called_once_with(first.message)
    second.consumer.acknowledge_cumulative.assert_called_once_with(second.message)

  def test_forwards_properties(self):
    instance, mock_producer = self._setup_mock_instance(forward_property=True)
    
    mock_msg = Mock()
    mock_msg.topic = "source-topic"
    mock_msg.message.message_id().serialize.return_value = b'msg-id'
    mock_msg.message.properties.return_value = {"custom-key": "custom-value"}
    
    instance.process_result("output-data", mock_msg)
    
    args, kwargs = mock_producer.send_async.call_args
    self.assertIn("custom-key", kwargs['properties'])
    self.assertEqual(kwargs['properties']["custom-key"], "custom-value")
    self.assertIn("__pfn_input_topic__", kwargs['properties'])

  def test_do_not_forward_properties(self):
    instance, mock_producer = self._setup_mock_instance(forward_property=False)
    
    mock_msg = Mock()
    mock_msg.topic = "source-topic"
    mock_msg.message.message_id().serialize.return_value = b'msg-id'
    mock_msg.message.properties.return_value = {"custom-key": "custom-value"}
    
    instance.process_result("output-data", mock_msg)
    
    args, kwargs = mock_producer.send_async.call_args
    self.assertNotIn("custom-key", kwargs['properties'])
    self.assertIn("__pfn_input_topic__", kwargs['properties'])


class TestProducerConfigFromSpec(unittest.TestCase):
  """Unit tests for the ProducerSpec -> create_producer() keyword translation."""

  def test_defaults_when_no_producer_spec(self):
    function_details = Function_pb2.FunctionDetails()
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config, {
      "batching_enabled": True,
      "batching_max_publish_delay_ms": 10,
    })

  def test_defaults_when_producer_spec_has_no_batching_spec(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.compressionType = Function_pb2.CompressionType.Value("ZSTD")
    config = util.producer_config_from_function_details(function_details)
    self.assertTrue(config["batching_enabled"])
    self.assertEqual(config["batching_max_publish_delay_ms"], 10)
    self.assertNotIn("batching_max_messages", config)
    self.assertNotIn("batching_type", config)

  def test_batching_can_be_disabled(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchingSpec.enabled = False
    config = util.producer_config_from_function_details(function_details)
    self.assertFalse(config["batching_enabled"])
    # the default delay is still reported; it is inert while batching is off
    self.assertEqual(config["batching_max_publish_delay_ms"], 10)

  def test_full_batching_spec_is_translated(self):
    function_details = Function_pb2.FunctionDetails()
    batching_spec = function_details.sink.producerSpec.batchingSpec
    batching_spec.enabled = True
    batching_spec.batchingMaxPublishDelayMs = 1
    batching_spec.batchingMaxMessages = 500
    batching_spec.batchingMaxBytes = 65536
    batching_spec.batchBuilder = "KEY_BASED"
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config, {
      "batching_enabled": True,
      "batching_max_publish_delay_ms": 1,
      "batching_max_messages": 500,
      "batching_max_allowed_size_in_bytes": 65536,
      "batching_type": pulsar.BatchingType.KeyBased,
    })

  def test_non_positive_values_fall_back_to_client_defaults(self):
    function_details = Function_pb2.FunctionDetails()
    batching_spec = function_details.sink.producerSpec.batchingSpec
    batching_spec.enabled = True
    batching_spec.batchingMaxPublishDelayMs = 0
    batching_spec.batchingMaxMessages = 0
    batching_spec.batchingMaxBytes = 0
    config = util.producer_config_from_function_details(function_details)
    # an explicit zero means "unset" in the protobuf, so the runtime default applies
    self.assertEqual(config["batching_max_publish_delay_ms"], 10)
    self.assertNotIn("batching_max_messages", config)
    self.assertNotIn("batching_max_allowed_size_in_bytes", config)

  def test_pending_message_limits_are_translated(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.maxPendingMessages = 2000
    function_details.sink.producerSpec.maxPendingMessagesAcrossPartitions = 8000
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config["max_pending_messages"], 2000)
    self.assertEqual(config["max_pending_messages_across_partitions"], 8000)

  def test_pending_message_limits_omitted_when_unset(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchingSpec.enabled = True
    config = util.producer_config_from_function_details(function_details)
    self.assertNotIn("max_pending_messages", config)
    self.assertNotIn("max_pending_messages_across_partitions", config)

  def test_producer_spec_batch_builder_is_honoured(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchBuilder = "KEY_BASED"
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config["batching_type"], pulsar.BatchingType.KeyBased)

  def test_batching_spec_batch_builder_overrides_producer_spec(self):
    # the Java runtime applies BatchingSpec.batchBuilder after ProducerSpec.batchBuilder
    # (ProducerBuilderFactory), so the nested value must win
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchBuilder = "KEY_BASED"
    function_details.sink.producerSpec.batchingSpec.enabled = True
    function_details.sink.producerSpec.batchingSpec.batchBuilder = "DEFAULT"
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config["batching_type"], pulsar.BatchingType.Default)

  def test_unknown_batch_builder_falls_back_to_default(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchBuilder = "SOMETHING_ELSE"
    config = util.producer_config_from_function_details(function_details)
    self.assertEqual(config["batching_type"], pulsar.BatchingType.Default)

  def test_none_function_details_yields_defaults(self):
    config = util.producer_config_from_function_details(None)
    self.assertEqual(config, {
      "batching_enabled": True,
      "batching_max_publish_delay_ms": 10,
    })


class TestSinkProducerBatchingConfig(unittest.TestCase):
  """The sink (output topic) producer must be built from the function's producerSpec."""

  def _create_producer_kwargs(self, function_details):
    mock_pulsar_client = Mock()
    mock_pulsar_client.create_producer.return_value = Mock()
    instance = PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                              'user_code', mock_pulsar_client, Mock(), 'test_cluster', 'test_url', None)
    instance.get_schema = Mock(return_value="DEFAULT_SCHEMA")
    instance.get_crypto_reader = Mock(return_value=None)
    instance.setup_producer()
    _, kwargs = mock_pulsar_client.create_producer.call_args
    return kwargs

  def test_effectively_once_skips_batch_timer(self):
    details = Function_pb2.FunctionDetails()
    details.sink.topic = "test_sink_topic"
    details.processingGuarantees = Function_pb2.ProcessingGuarantees.Value("EFFECTIVELY_ONCE")
    self.assertFalse(self._create_producer_kwargs(details)["batching_enabled"])

  def test_defaults_are_unchanged_without_a_producer_spec(self):
    # backwards compatibility: a function with no producer configuration must keep batching on
    # with a 10ms maximum publish delay, exactly as before this was configurable
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    kwargs = self._create_producer_kwargs(function_details)
    self.assertTrue(kwargs["batching_enabled"])
    self.assertEqual(kwargs["batching_max_publish_delay_ms"], 10)
    self.assertTrue(kwargs["block_if_queue_full"])

  def test_batching_disabled_reaches_the_producer(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    function_details.sink.producerSpec.batchingSpec.enabled = False
    kwargs = self._create_producer_kwargs(function_details)
    self.assertFalse(kwargs["batching_enabled"])

  def test_batching_settings_reach_the_producer(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    batching_spec = function_details.sink.producerSpec.batchingSpec
    batching_spec.enabled = True
    batching_spec.batchingMaxPublishDelayMs = 2
    batching_spec.batchingMaxMessages = 100
    batching_spec.batchingMaxBytes = 4096
    function_details.sink.producerSpec.maxPendingMessages = 500
    kwargs = self._create_producer_kwargs(function_details)
    self.assertTrue(kwargs["batching_enabled"])
    self.assertEqual(kwargs["batching_max_publish_delay_ms"], 2)
    self.assertEqual(kwargs["batching_max_messages"], 100)
    self.assertEqual(kwargs["batching_max_allowed_size_in_bytes"], 4096)
    self.assertEqual(kwargs["max_pending_messages"], 500)

  def test_key_based_batch_builder_still_reaches_the_producer(self):
    # this was the one producerSpec field the sink producer already honoured; keep it working
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    function_details.sink.producerSpec.batchBuilder = "KEY_BASED"
    kwargs = self._create_producer_kwargs(function_details)
    self.assertEqual(kwargs["batching_type"], pulsar.BatchingType.KeyBased)


class TestContextPublishBatchingConfig(unittest.TestCase):
  """context.publish() producers must be built from the same producerSpec as the sink producer."""

  def _create_producer_kwargs(self, function_details):
    instance_config = InstanceConfig('test_instance_id', 'test_function_id', 'test_function_version',
                                     function_details, 100)
    pulsar_client = Mock()
    producer = Mock()
    producer.send_async = Mock(return_value=None)
    pulsar_client.create_producer = Mock(return_value=producer)
    context_impl = ContextImpl(instance_config, log.Log, pulsar_client, __file__, None, None, None, None, None)

    msg = Message()
    msg.message_id = Mock(return_value="test_message_id")
    msg.partition_key = Mock(return_value="test_key")
    context_impl.set_current_message_context(msg, "test_topic_name")
    context_impl.publish("test_topic_name", "test_message")

    _, kwargs = pulsar_client.create_producer.call_args
    return kwargs

  def test_defaults_are_unchanged_without_a_producer_spec(self):
    kwargs = self._create_producer_kwargs(Function_pb2.FunctionDetails())
    self.assertTrue(kwargs["batching_enabled"])
    self.assertEqual(kwargs["batching_max_publish_delay_ms"], 10)
    self.assertTrue(kwargs["block_if_queue_full"])

  def test_batching_disabled_reaches_the_producer(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchingSpec.enabled = False
    kwargs = self._create_producer_kwargs(function_details)
    self.assertFalse(kwargs["batching_enabled"])

  def test_batching_settings_reach_the_producer(self):
    function_details = Function_pb2.FunctionDetails()
    batching_spec = function_details.sink.producerSpec.batchingSpec
    batching_spec.enabled = True
    batching_spec.batchingMaxPublishDelayMs = 5
    batching_spec.batchingMaxMessages = 250
    kwargs = self._create_producer_kwargs(function_details)
    self.assertEqual(kwargs["batching_max_publish_delay_ms"], 5)
    self.assertEqual(kwargs["batching_max_messages"], 250)

  def test_batch_builder_reaches_the_producer(self):
    # context.publish() previously ignored batchBuilder entirely
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.producerSpec.batchBuilder = "KEY_BASED"
    kwargs = self._create_producer_kwargs(function_details)
    self.assertEqual(kwargs["batching_type"], pulsar.BatchingType.KeyBased)

class TestNegativeAckRedeliveryDelay(unittest.TestCase):
  """Covers SourceSpec.negativeAckRedeliveryDelayMs reaching the consumer.

  The runtime negatively acknowledges on failure but never configured the delay, so the client
  default of 60s always applied. The Java runtime guards on > 0 in JavaInstanceRunnable.
  """

  def _instance(self, delay_ms=None):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    if delay_ms is not None:
      function_details.source.negativeAckRedeliveryDelayMs = delay_ms

    return PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                          'user_code', Mock(), Mock(), 'test_cluster', 'test_url', None)

  def test_positive_delay_is_forwarded(self):
    args = self._instance(delay_ms=5000).get_negative_ack_args()
    self.assertEqual({"negative_ack_redelivery_delay_ms": 5000}, args)

  def test_unset_delay_is_omitted(self):
    # proto3 scalar with no presence: unset reads as 0. The argument must be omitted rather than
    # sent - subscribe() validates it with _check_type(int), so None would fail for every function
    # that does not set it, and 0 would mean immediate redelivery instead of the 60s default.
    self.assertEqual({}, self._instance().get_negative_ack_args())

  def test_explicit_zero_is_omitted(self):
    self.assertEqual({}, self._instance(delay_ms=0).get_negative_ack_args())

  def test_result_is_splattable_into_subscribe_kwargs(self):
    # The value is consumed via **nack_args and consumer_args.update(...), so it must be a dict
    # with exactly the keyword subscribe() expects.
    args = self._instance(delay_ms=250).get_negative_ack_args()
    self.assertIsInstance(args, dict)
    self.assertEqual(["negative_ack_redelivery_delay_ms"], list(args.keys()))

class TestConsumerSubscribeArgs(unittest.TestCase):
  """The dead letter policy must actually reach Client.subscribe().

  get_dead_letter_policy() returning the right object is only half of it: setup_consumers()
  subscribes on two paths - source.topicsToSerDeClassName and source.inputSpecs, the latter also
  covering the regex variant - and the policy has to reach the client on each. Without this, the
  policy could be dropped from one call site, or passed under a keyword the client does not accept,
  and the rest of the suite would stay green.
  """

  def _subscribe_kwargs(self, max_message_retries=None, dead_letter_topic=None,
                        via_input_specs=False, regex=False, configure=None):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    if configure is not None:
      configure(function_details)
    if max_message_retries is not None:
      function_details.retryDetails.maxMessageRetries = max_message_retries
    if dead_letter_topic is not None:
      function_details.retryDetails.deadLetterTopic = dead_letter_topic

    topic = "persistent://public/default/.*" if regex else "persistent://public/default/in"
    if via_input_specs:
      consumer_conf = function_details.source.inputSpecs[topic]
      consumer_conf.isRegexPattern = regex
    else:
      function_details.source.topicsToSerDeClassName[topic] = ""

    mock_pulsar_client = Mock()
    instance = PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                              'user_code', mock_pulsar_client, Mock(), 'test_cluster', 'test_url',
                              None)
    instance.get_schema = Mock(return_value="DEFAULT_SCHEMA")
    instance.get_crypto_reader = Mock(return_value=None)
    instance.setup_consumers()

    self.assertEqual(1, mock_pulsar_client.subscribe.call_count)
    _, kwargs = mock_pulsar_client.subscribe.call_args
    return kwargs

  def test_policy_reaches_the_topics_to_serde_path(self):
    kwargs = self._subscribe_kwargs(max_message_retries=3,
                                    dead_letter_topic="persistent://public/default/my-dlq")

    policy = kwargs["dead_letter_policy"]
    self.assertEqual(3, policy.max_redeliver_count)
    self.assertEqual("persistent://public/default/my-dlq", policy.dead_letter_topic)

  def test_policy_reaches_the_input_specs_path(self):
    kwargs = self._subscribe_kwargs(max_message_retries=3,
                                    dead_letter_topic="persistent://public/default/my-dlq",
                                    via_input_specs=True)

    policy = kwargs["dead_letter_policy"]
    self.assertEqual(3, policy.max_redeliver_count)
    self.assertEqual("persistent://public/default/my-dlq", policy.dead_letter_topic)

  def test_policy_reaches_the_regex_path(self):
    kwargs = self._subscribe_kwargs(max_message_retries=3,
                                    dead_letter_topic="persistent://public/default/my-dlq",
                                    via_input_specs=True, regex=True)

    self.assertEqual(3, kwargs["dead_letter_policy"].max_redeliver_count)

  def test_policy_reaches_subscribe_for_a_non_shared_consumer_type(self):
    # setup_consumers() derives the consumer type two lines above the policy, so this is where a
    # subscription-type gate would go now that get_dead_letter_policy() no longer sees one - and
    # TestDeadLetterPolicy's own tests cannot see it there.
    #
    # Every other FunctionDetails in this class leaves retainOrdering, retainKeyOrdering,
    # processingGuarantees and source.subscriptionType at their proto defaults, so mode is always
    # Shared - precisely the value such a gate would let through. Each case below drives mode to
    # something else: retainOrdering, EFFECTIVELY_ONCE and a FAILOVER subscriptionType select
    # Failover, retainKeyOrdering selects KeyShared. Covering both non-default modes pins the
    # intent against any gate shape, not just one that happens to spare KeyShared.
    def retain_ordering(details):
      details.retainOrdering = True

    def effectively_once(details):
      details.processingGuarantees = Function_pb2.ProcessingGuarantees.Value("EFFECTIVELY_ONCE")

    def failover_subscription(details):
      details.source.subscriptionType = Function_pb2.SubscriptionType.Value("FAILOVER")

    def retain_key_ordering(details):
      details.retainKeyOrdering = True

    for label, configure in (("retainOrdering", retain_ordering),
                             ("EFFECTIVELY_ONCE", effectively_once),
                             ("FAILOVER subscriptionType", failover_subscription),
                             ("retainKeyOrdering", retain_key_ordering)):
      with self.subTest(selects_consumer_type_via=label):
        kwargs = self._subscribe_kwargs(max_message_retries=3,
                                        dead_letter_topic="persistent://public/default/my-dlq",
                                        configure=configure)

        policy = kwargs["dead_letter_policy"]
        self.assertIsNotNone(policy)
        self.assertEqual(3, policy.max_redeliver_count)
        self.assertEqual("persistent://public/default/my-dlq", policy.dead_letter_topic)

  def test_consumer_name_reaches_the_input_specs_path(self):
    def consumer_name(details):
      details.tenant = "public"
      details.namespace = "default"
      details.name = "my-function"
      details.source.inputSpecs["persistent://public/default/in"].consumerProperties["consumerName"] = "my-consumer"

    kwargs = self._subscribe_kwargs(via_input_specs=True, configure=consumer_name)

    self.assertEqual("my-consumer", kwargs["consumer_name"])
    self.assertEqual({"application": "pulsar-function", "id": "public/default/my-function",
                      "instance_id": "test_instance"}, kwargs["properties"])

  def test_consumer_name_reaches_the_regex_path(self):
    def consumer_name(details):
      details.source.inputSpecs["persistent://public/default/.*"].consumerProperties["consumerName"] = "my-consumer"

    kwargs = self._subscribe_kwargs(via_input_specs=True, regex=True, configure=consumer_name)

    self.assertEqual("my-consumer", kwargs["consumer_name"])

  def test_unsupported_consumer_properties_are_logged_and_ignored(self):
    def consumer_properties(details):
      details.source.timeoutMs = 30000
      details.source.inputSpecs["persistent://public/default/in"].consumerProperties["ackTimeoutMillis"] = "5000"

    with patch("python_instance.Log") as mock_log:
      kwargs = self._subscribe_kwargs(via_input_specs=True, configure=consumer_properties)

    self.assertNotIn("consumer_name", kwargs)
    self.assertNotIn("ackTimeoutMillis", kwargs["properties"])
    self.assertEqual(30000, kwargs["unacked_messages_timeout_ms"])
    self.assertTrue(any("ackTimeoutMillis" in call.args[0] for call in mock_log.warning.call_args_list))

  def test_no_consumer_properties_adds_no_arguments(self):
    self.assertNotIn("consumer_name", self._subscribe_kwargs(via_input_specs=True))

  def test_keyword_is_passed_as_none_without_retry_details(self):
    # The keyword is always passed, so the runtime requires pulsar-client-python 3.3.0 or newer -
    # see README.md. Client.subscribe() guards with "if dead_letter_policy:", so None is a no-op
    # there. Both paths must agree on this; one of them dropping the keyword would be the kind of
    # drift this class exists to catch.
    self.assertIsNone(self._subscribe_kwargs()["dead_letter_policy"])
    self.assertIsNone(self._subscribe_kwargs(via_input_specs=True)["dead_letter_policy"])


class TestDeadLetterPolicy(unittest.TestCase):
  """Covers FunctionDetails.retryDetails -> ConsumerDeadLetterPolicy.

  The Java runtime applies these in JavaInstanceRunnable (guarded on hasRetryDetails) and
  PulsarSource (maxMessageRetries >= 0, deadLetterTopic only when non-empty). The Python runtime
  previously ignored retryDetails entirely.

  The configured redelivery count is passed straight through, matching Java: PulsarSource builds a
  policy for any value >= 0 and ConsumerBuilderImpl.deadLetterPolicy then rejects anything below 1.
  Whether a subscription type can act on the policy is a client concern, so the runtime does not
  gate on it.
  """

  def _instance(self, max_message_retries=None, dead_letter_topic=None, configure=None):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    if max_message_retries is not None:
      function_details.retryDetails.maxMessageRetries = max_message_retries
    if dead_letter_topic is not None:
      function_details.retryDetails.deadLetterTopic = dead_letter_topic
    if configure is not None:
      configure(function_details)

    return PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                          'user_code', Mock(), Mock(), 'test_cluster', 'test_url', None)

  def test_no_retry_details_means_no_policy(self):
    instance = self._instance()
    self.assertIsNone(instance.get_dead_letter_policy())

  def test_policy_built_from_retry_details(self):
    instance = self._instance(max_message_retries=3,
                              dead_letter_topic="persistent://public/default/my-dlq")
    policy = instance.get_dead_letter_policy()

    self.assertIsNotNone(policy)
    self.assertEqual(3, policy.max_redeliver_count)
    self.assertEqual("persistent://public/default/my-dlq", policy.dead_letter_topic)

  def test_empty_dead_letter_topic_defers_to_client_default(self):
    # An unset deadLetterTopic reads as "" from the proto and is forwarded as configured. The
    # client treats an empty topic as unset: ConsumerDeadLetterPolicy skips the builder call only
    # for None, and DeadLetterPolicyBuilder.deadLetterTopic("") leaves getDeadLetterTopic() == "",
    # which is exactly what an unset policy reports. Either way the client derives
    # "<topic>-<subscription>-DLQ".
    #
    # So what is pinned here is the runtime's half of that: retryDetails without a topic still
    # produces a policy carrying the redelivery count, and the runtime does not invent a DLQ name
    # of its own.
    instance = self._instance(max_message_retries=2)
    policy = instance.get_dead_letter_policy()

    self.assertIsNotNone(policy)
    self.assertEqual(2, policy.max_redeliver_count)
    self.assertEqual("", policy.dead_letter_topic)

  def test_zero_retries_fails_fast(self):
    # Java does not start with this value either: PulsarSource forwards 0 and
    # ConsumerBuilderImpl.deadLetterPolicy rejects "MaxRedeliverCount must be > 0". Returning None
    # here instead would let localrun - which bypasses validateNonJavaFunction - start with retries
    # silently disabled while Java fails.
    instance = self._instance(max_message_retries=0,
                              dead_letter_topic="persistent://public/default/my-dlq")
    with self.assertRaises(ValueError):
      instance.get_dead_letter_policy()

  def test_negative_retries_fails_fast(self):
    instance = self._instance(max_message_retries=-1)
    with self.assertRaises(ValueError):
      instance.get_dead_letter_policy()

  def test_policy_is_not_gated_on_subscription_type(self):
    # Subscription-type support is a client concern; the Java runtime always forwards a configured
    # policy. Gating here would add a second support matrix that can drift from the client.
    #
    # Each case below is one the earlier revision's gate suppressed the policy for. run() derives
    # the consumer type from FunctionDetails - retainOrdering, EFFECTIVELY_ONCE and a FAILOVER
    # subscriptionType each select Failover, and retainKeyOrdering selects KeyShared - so a gate
    # reintroduced here would have to read one of these, and would fail this test. A default
    # instance selects Shared, which the gate allowed, so it cannot pin this on its own.
    def retain_ordering(details):
      details.retainOrdering = True

    def effectively_once(details):
      details.processingGuarantees = Function_pb2.ProcessingGuarantees.Value("EFFECTIVELY_ONCE")

    def failover_subscription(details):
      details.source.subscriptionType = Function_pb2.SubscriptionType.Value("FAILOVER")

    def retain_key_ordering(details):
      details.retainKeyOrdering = True

    for label, configure in (("retainOrdering", retain_ordering),
                             ("EFFECTIVELY_ONCE", effectively_once),
                             ("FAILOVER subscriptionType", failover_subscription),
                             ("retainKeyOrdering", retain_key_ordering)):
      with self.subTest(selects_consumer_type_via=label):
        instance = self._instance(max_message_retries=3,
                                  dead_letter_topic="persistent://public/default/my-dlq",
                                  configure=configure)
        policy = instance.get_dead_letter_policy()

        self.assertIsNotNone(policy)
        self.assertEqual(3, policy.max_redeliver_count)
        self.assertEqual("persistent://public/default/my-dlq", policy.dead_letter_topic)



class TestConsumerCryptoFailureAction(unittest.TestCase):
  """Covers ConsumerSpec.cryptoSpec.consumerCryptoFailureAction reaching the consumer.

  The Java runtime applies the configured action in PulsarSource (cb.cryptoFailureAction(...));
  the Python runtime dropped it, so the client default (FAIL) always applied and a configured
  DISCARD or CONSUME was silently ignored.
  """

  def _instance_and_consumer_conf(self, failure_action=None, with_crypto_spec=False):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    consumer_spec = function_details.source.inputSpecs["test_input_topic"]
    if failure_action is not None:
      consumer_spec.cryptoSpec.consumerCryptoFailureAction = failure_action
    elif with_crypto_spec:
      # a cryptoSpec present with the action left unset reads as the proto3 default (FAIL)
      consumer_spec.cryptoSpec.cryptoKeyReaderClassName = "test.CryptoKeyReader"

    instance = PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                              'user_code', Mock(), Mock(), 'test_cluster', 'test_url', None)
    consumer_conf = instance.instance_config.function_details.source.inputSpecs["test_input_topic"]
    return instance, consumer_conf

  def test_action_is_omitted_without_a_crypto_spec(self):
    # subscribe() validates crypto_failure_action with _check_type rather than
    # _check_type_or_none, so it must be omitted rather than passed as None - passing None
    # would fail for every function that does not configure crypto at all.
    instance, consumer_conf = self._instance_and_consumer_conf()
    self.assertEqual({}, instance.get_crypto_failure_action_args(consumer_conf))

  def test_unset_action_in_a_present_crypto_spec_keeps_the_client_default(self):
    # proto3 enum default (FAIL) equals the client default, so a cryptoSpec that does not set
    # the action leaves the pre-change behavior in place.
    instance, consumer_conf = self._instance_and_consumer_conf(with_crypto_spec=True)
    args = instance.get_crypto_failure_action_args(consumer_conf)
    self.assertEqual(pulsar.ConsumerCryptoFailureAction.FAIL, args["crypto_failure_action"])

  def test_discard_is_forwarded(self):
    instance, consumer_conf = self._instance_and_consumer_conf(
        failure_action=Function_pb2.CryptoSpec.FailureAction.Value("DISCARD"))
    args = instance.get_crypto_failure_action_args(consumer_conf)
    self.assertEqual(pulsar.ConsumerCryptoFailureAction.DISCARD, args["crypto_failure_action"])

  def test_consume_is_forwarded(self):
    instance, consumer_conf = self._instance_and_consumer_conf(
        failure_action=Function_pb2.CryptoSpec.FailureAction.Value("CONSUME"))
    args = instance.get_crypto_failure_action_args(consumer_conf)
    self.assertEqual(pulsar.ConsumerCryptoFailureAction.CONSUME, args["crypto_failure_action"])

  def test_producer_only_send_falls_back_to_fail(self):
    # SEND only exists for producers; a consumer cannot honor it, so fall back to the client
    # default rather than crash the instance at startup.
    instance, consumer_conf = self._instance_and_consumer_conf(
        failure_action=Function_pb2.CryptoSpec.FailureAction.Value("SEND"))
    args = instance.get_crypto_failure_action_args(consumer_conf)
    self.assertEqual(pulsar.ConsumerCryptoFailureAction.FAIL, args["crypto_failure_action"])

  def test_result_is_splattable_into_subscribe_kwargs(self):
    # The value is consumed via consumer_args.update(...), so it must be a dict with exactly the
    # keyword subscribe() expects.
    instance, consumer_conf = self._instance_and_consumer_conf(
        failure_action=Function_pb2.CryptoSpec.FailureAction.Value("DISCARD"))
    args = instance.get_crypto_failure_action_args(consumer_conf)
    self.assertIsInstance(args, dict)
    self.assertEqual(["crypto_failure_action"], list(args.keys()))

  def test_action_reaches_subscribe_on_the_input_specs_paths(self):
    # The helper returning the right dict is only half of it: setup_consumers() has to pass it to
    # Client.subscribe(), on the plain and the regex inputSpecs paths alike.
    def discard(regex):
      def configure(details):
        topic = "persistent://public/default/.*" if regex else "persistent://public/default/in"
        details.source.inputSpecs[topic].cryptoSpec.consumerCryptoFailureAction = \
          Function_pb2.CryptoSpec.FailureAction.Value("DISCARD")
      return configure

    subscribe_args = TestConsumerSubscribeArgs()
    for regex in (False, True):
      with self.subTest(regex=regex):
        kwargs = subscribe_args._subscribe_kwargs(via_input_specs=True, regex=regex,
                                                  configure=discard(regex))
        self.assertEqual(pulsar.ConsumerCryptoFailureAction.DISCARD, kwargs["crypto_failure_action"])

  def test_action_is_not_passed_to_subscribe_without_a_crypto_spec(self):
    kwargs = TestConsumerSubscribeArgs()._subscribe_kwargs(via_input_specs=True)
    self.assertNotIn("crypto_failure_action", kwargs)


class TestGetCryptoReader(unittest.TestCase):
  """Covers get_crypto_reader() for functions that do not configure crypto.

  An unset cryptoSpec reads as an empty default message rather than None, so every function
  without crypto used to log "Failed to load the crypto key reader from spec" for its producer
  and for each input topic (json.loads("") raised).
  """

  def _instance(self):
    function_details = Function_pb2.FunctionDetails()
    function_details.sink.topic = "test_sink_topic"
    return PythonInstance('test_instance', 'test_func', '1.0', function_details, 100, 30,
                          'user_code', Mock(), Mock(), 'test_cluster', 'test_url', None)

  def test_unset_crypto_spec_yields_no_reader_and_no_error(self):
    instance = self._instance()
    details = instance.instance_config.function_details
    for label, crypto_spec in (("producer", details.sink.producerSpec.cryptoSpec),
                               ("consumer", details.source.inputSpecs["test_input_topic"].cryptoSpec),
                               ("None", None)):
      with self.subTest(spec=label), patch('python_instance.Log') as log_mock:
        self.assertIsNone(instance.get_crypto_reader(crypto_spec))
        log_mock.error.assert_not_called()

  def test_partial_default_reader_config_still_logs_an_error(self):
    # A spec that does configure the default reader but leaves out a key path is a
    # misconfiguration, so it must still be reported rather than silently disable encryption.
    crypto_spec = Function_pb2.CryptoSpec()
    crypto_spec.cryptoKeyReaderConfig = '{"public_key_path": "/keys/public.pem"}'
    with patch('python_instance.Log') as log_mock:
      self.assertIsNone(self._instance().get_crypto_reader(crypto_spec))
      log_mock.error.assert_called_once()

  def test_custom_reader_class_without_config_is_built_with_no_arguments(self):
    crypto_spec = Function_pb2.CryptoSpec()
    crypto_spec.cryptoKeyReaderClassName = "test.CryptoKeyReader"
    reader_class = Mock()
    with patch('python_instance.util.import_class', return_value=reader_class):
      reader = self._instance().get_crypto_reader(crypto_spec)
    reader_class.assert_called_once_with()
    self.assertIs(reader_class.return_value, reader)
