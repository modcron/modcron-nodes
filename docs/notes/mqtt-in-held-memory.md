# What MQTT In counts for a held message

A QoS 1 or 2 message the flow has not taken is held, and counts in the server's connections memory (`modcron.connections.memory`) until it is acknowledged. That memory is the only bound: how many messages come is the broker's in-flight window, up to 65,535 on one connection.

A message counts for its length plus `MqttReadGate.HELD_EXTRA_BYTES`, for the objects around it: its place in line, the index by packet id, and the MQTT client's own records.

## How the extra was measured

`MqttHeldCostSmallHeapMain`, at a 512 MB heap with the image's collector (G1): a stand-in broker sends one-byte messages on a seven-character topic at once to one MQTT In whose flow takes none. The figure is the used heap after a collection with all of them held, less the same before they came, by their number.

| QoS | Messages held | Heap each |
|---|---|---|
| 1 | 20,000 | 346 bytes |
| 1 | 60,000 | 352 bytes (twice) |
| 2 | 20,000 | 546 bytes |
| 2 | 60,000 | 568 bytes |

768 bytes is the highest figure, rounded up, with some left for what is held only while a message arrives. Before, a message counted for its length plus 16 bytes.

`MqttHeldCostSmallHeapTest` runs the same and fails when a message holds more than it counts for.

## QoS 2 messages waiting for their PUBREL

With *Keep messages while away* a message takes its room before it is read. A QoS 2 message is handed over only at the broker's PUBREL, which comes behind the messages sent meanwhile on the same connection. If those messages alone fill the room, the connection would stop reading before the PUBREL arrives, and the QoS 2 message would wait until the connection closes. So while no message of the connection waits for the flow, messages of up to 8 KB are read without room of their own, together at most 64 KB, which is what the connections memory counts for the client itself. They take their room when they are handed over.
