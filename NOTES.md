# Implementation Notes

## Overview
This project implements a distributed messaging and replicated key-value storage system consisting of three nodes: node-a, node-b, and node-c. The main objective is to maintain message ordering and data consistency in an unreliable network environment using logical clocks.

## Implementation
The implementation covers the following components:

1. **Lamport Clocks:** Each node maintains a logical counter that is incremented when sending or receiving messages. This ensures the correct ordering of causally related events.

2. **Vector Clocks:** Each message contains a vector clock representing the event history of its sender. These clocks help identify causal relationships and concurrent events.

3. **Causal Message Ordering:** Messages are temporarily buffered when their dependencies have not yet been received. They are delivered only when the required preceding messages are available.

4. **Replicated Key-Value Store:** Each node maintains a local copy of the store. Vector clocks are used to track versions and identify conflicts. Concurrent versions are preserved rather than incorrectly overwritten.

5. **Fault Tolerance:** The system handles temporary network failures by retrying message delivery and replicating updates after connectivity is restored.

## Testing
The implementation was tested using the provided automated test suite. All required tests passed through GitHub Actions, including tests involving network failures, message delivery, causal ordering, and replicated storage.

## Limitations and Design Decisions
The implementation keeps data in memory, so data is not persistent across server restarts. The replicated store can preserve concurrent versions, but the assignment's specified limitation regarding multiple writes from the same node with identical old contexts remains.

Part 6 (Chandy-Lamport Snapshot) was not implemented because this submission is an individual project and the feature is optional for individual students.

## Conclusion
The project demonstrates the practical application of Lamport clocks, vector clocks, causal ordering, and replicated storage in distributed systems. The automated tests confirm that the implemented functionality satisfies the tested requirements.
