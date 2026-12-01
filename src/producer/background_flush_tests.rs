//! A background flush against librdkafka's in-process mock cluster.
//!
//! Every producer here lingers for a minute, far longer than a test waits, so a message that is
//! delivered within a test's deadline was sent by a flush.

use std::sync::mpsc::{self, Receiver, Sender};
use std::time::Instant;

use super::*;
use crate::client::ClientContext;
use crate::mocking::MockCluster;

const TOPIC: &str = "background_flush";

/// How long a test waits for a message to be delivered. It ends as soon as the message is.
const DELIVERY_DEADLINE: Duration = Duration::from_secs(30);

/// How long a message that lingers is watched for a delivery that must not come.
const LINGERING_WATCH: Duration = Duration::from_millis(500);

/// Reports each delivery callback's message by its opaque.
struct Deliveries {
    delivered: Sender<usize>,
}

impl ClientContext for Deliveries {}

impl ProducerContext for Deliveries {
    type DeliveryOpaque = Box<usize>;

    fn delivery(&self, result: &DeliveryResult<'_>, message: Box<usize>) {
        if result.is_ok() {
            // A test that ended stops listening, and the purge of its producer reports after it.
            let _ = self.delivered.send(*message);
        }
    }
}

/// A producer that lingers for a minute, and the messages it delivers.
fn lingering_producer(
    cluster: &MockCluster<'_, DefaultProducerContext>,
) -> (ThreadedProducer<Deliveries>, Receiver<usize>) {
    let (delivered, deliveries) = mpsc::channel();
    let producer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("linger.ms", "60000")
        .create_with_context::<_, ThreadedProducer<Deliveries>>(Deliveries { delivered })
        .expect("the test producer is created");
    (producer, deliveries)
}

fn cluster() -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).expect("the mock cluster starts");
    cluster
        .create_topic(TOPIC, 1, 1)
        .expect("the mock cluster creates the topic");
    cluster
}

fn send(producer: &ThreadedProducer<Deliveries>, message: usize) {
    producer
        .send(
            BaseRecord::<(), str, _>::with_opaque_to(TOPIC, Box::new(message))
                .payload("a message that lingers"),
        )
        .map_err(|(error, _)| error)
        .expect("the producer takes the message");
}

/// Waits for `expected` to be delivered, each once and in this order.
fn assert_delivered(deliveries: &Receiver<usize>, expected: impl IntoIterator<Item = usize>) {
    let deadline = Instant::now() + DELIVERY_DEADLINE;
    for message in expected {
        let delivered = deliveries
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .unwrap_or_else(|error| panic!("message {message} was not delivered: {error}"));
        assert_eq!(delivered, message);
    }
}

fn assert_lingers(producer: &ThreadedProducer<Deliveries>, deliveries: &Receiver<usize>) {
    if let Ok(message) = deliveries.recv_timeout(LINGERING_WATCH) {
        panic!("message {message} was delivered without lingering");
    }
    assert_eq!(producer.in_flight_count(), 1, "the message still lingers");
}

#[test]
fn a_background_flush_sends_what_a_lingering_producer_holds() {
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    send(&producer, 0);
    assert_lingers(&producer, &deliveries);
    send(&producer, 1);
    send(&producer, 2);

    let _flush = producer.flush_in_background();

    assert_delivered(&deliveries, 0..3);
}

#[test]
fn a_message_taken_during_a_background_flush_does_not_linger() {
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    // The producer holds nothing when the flush starts, so its rounds wait for a message.
    let _flush = producer.flush_in_background();

    for message in 0..3 {
        send(&producer, message);
        assert_delivered(&deliveries, [message]);
    }
}

#[test]
fn messages_linger_again_once_the_background_flush_is_dropped() {
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    let flush = producer.flush_in_background();
    send(&producer, 0);
    assert_delivered(&deliveries, [0]);

    drop(flush);
    // The round in progress while the guard was dropped ends first.
    std::thread::sleep(FLUSH_ROUND * 10);
    send(&producer, 1);
    assert_lingers(&producer, &deliveries);

    let _flush = producer.flush_in_background();
    assert_delivered(&deliveries, [1]);
}

#[test]
fn overlapping_background_flushes_end_with_the_last() {
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    let first = producer.flush_in_background();
    let second = producer.clone().flush_in_background();

    drop(first);
    std::thread::sleep(FLUSH_ROUND * 10);
    send(&producer, 0);
    assert_delivered(&deliveries, [0]);

    drop(second);
    std::thread::sleep(FLUSH_ROUND * 10);
    send(&producer, 1);
    assert_lingers(&producer, &deliveries);
}

/// A background flush starts at once: the polling thread does not finish the poll it is waiting in
/// first. Each of many flushes of an idle producer starts at another point of that poll, so their
/// mean start would be half a poll without the wake.
#[test]
fn a_background_flush_ends_the_poll_its_thread_waits_in() {
    const FLUSHES: usize = 20;
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    {
        // The first message also waits for the producer to connect.
        let _flush = producer.flush_in_background();
        send(&producer, 0);
        assert_delivered(&deliveries, [0]);
    }
    let mut waited = Duration::ZERO;
    for message in 1..=FLUSHES {
        // The thread is in the poll it started when the last flush was dropped.
        std::thread::sleep(POLL_ROUND / 3);
        send(&producer, message);
        let started = Instant::now();
        let _flush = producer.flush_in_background();
        assert_delivered(&deliveries, [message]);
        waited += started.elapsed();
    }
    let mean = waited / u32::try_from(FLUSHES).expect("the number of flushes fits u32");
    assert!(
        mean < POLL_ROUND / 2,
        "a flush took {mean:?} on average, as if each waited for the poll to end"
    );
}

/// The delivery callbacks of many batches are executed while the flush goes on, rather than one of
/// them in each of its rounds.
#[test]
fn a_background_flush_executes_every_delivery_callback_that_is_ready() {
    const MESSAGES: usize = 2_000;
    let cluster = cluster();
    let (delivered, deliveries) = mpsc::channel();
    // One message for each batch, and so one delivery event for each message.
    let producer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("linger.ms", "60000")
        .set("batch.num.messages", "1")
        .create_with_context::<_, ThreadedProducer<Deliveries>>(Deliveries { delivered })
        .expect("the test producer is created");
    let _flush = producer.flush_in_background();
    let started = Instant::now();
    for message in 0..MESSAGES {
        send(&producer, message);
    }
    for _ in 0..MESSAGES {
        deliveries
            .recv_timeout(DELIVERY_DEADLINE)
            .expect("every message is delivered");
    }
    let one_for_each_round = FLUSH_ROUND * u32::try_from(MESSAGES).expect("the count fits u32");
    assert!(
        started.elapsed() < one_for_each_round,
        "delivering {MESSAGES} messages took {:?}",
        started.elapsed()
    );
}

/// Destroying a producer does not wait for a background flush, or for the broker it waits for.
#[test]
fn a_producer_is_destroyed_during_a_background_flush_its_broker_does_not_answer() {
    let cluster = cluster();
    let (producer, deliveries) = lingering_producer(&cluster);
    {
        let _flush = producer.flush_in_background();
        send(&producer, 0);
        assert_delivered(&deliveries, [0]);
    }
    cluster
        .broker_round_trip_time(1, Duration::from_secs(3600))
        .expect("the mock broker holds its answers");
    send(&producer, 1);
    let flush = producer.flush_in_background();
    std::thread::sleep(FLUSH_ROUND * 10);
    assert_eq!(
        producer.in_flight_count(),
        1,
        "the broker does not answer the message"
    );

    let started = Instant::now();
    drop(producer);

    assert!(
        started.elapsed() < Duration::from_secs(30),
        "destroying the producer took {:?}",
        started.elapsed()
    );
    // A guard that outlives its producer flushes nothing.
    drop(flush);
}
