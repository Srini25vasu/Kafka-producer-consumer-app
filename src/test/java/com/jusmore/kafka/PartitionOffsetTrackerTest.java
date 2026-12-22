package com.jusmore.kafka;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

public class PartitionOffsetTrackerTest {

  @Test
  void commitsOnlyContiguousCompletedOffsets() {
    var tracker = new VirtualThreadKafkaConsumer.PartitionOffsetTracker();
    tracker.markInFlight(0);
    tracker.markInFlight(1);
    tracker.markInFlight(2);

    // Offset 0 läuft noch. Offset 0 is fertig -> Kein Commit möglich
    tracker.markCompleted(1);
    /*
     verifies that no commit is ready yet. Offset 1 has completed, but offset 0 is still in flight,
     so the tracker must not advance past the gap.
     */
    assertNull(tracker.drainCommittableNextOffset());

    // Offset 0 ist fertig -> 0 und 1 sind zusammenhängend -> next offset 2
    tracker.markCompleted(0);
    /*
    verifies that after offset 0 completes, offsets 0 and 1 are both complete and contiguous. The tracker returns 2
    because Kafka commits the next offset to consume, not the last completed one.
     */
    assertEquals(2L, tracker.drainCommittableNextOffset());

    // Bereits drainter Offset wird nicht doppelt geliefert
    assertNull(tracker.drainCommittableNextOffset());

    //Offset 2 is fertig -> Next offset 3
    tracker.markCompleted(2);
    assertEquals(3L, tracker.drainCommittableNextOffset());
  }

  @Test
  void handlesDuplicateCompletionsSafely() {
    var tracker = new VirtualThreadKafkaConsumer.PartitionOffsetTracker();
    tracker.markInFlight(5);
    tracker.markCompleted(5);
    tracker.markCompleted(5); // Duplicate completion
    assertEquals(6L, tracker.drainCommittableNextOffset());

  }
}
