# MQTT In: the life of a packet id

How MQTT In treats a QoS 1 or QoS 2 message's packet id, from its arrival until it is forgotten. For each state it says what happens when the connection is made again, when the node is started again, when MQTT In closes the connection for a message it has no room to read, when the broker sends the message again on the same connection, and when the broker uses the id again for a new message. Unless a row says otherwise, the service has "Keep messages while away" set (a kept session).

The rule behind every choice: where MQTT In cannot tell a message sent again from a new one, it hands the message over. QoS 1 is "at least once" from the broker's side, so a message taken twice is better than a message lost. "Never send twice" applies to what MQTT In sends, not to dropping what a broker sends it.

Handed over: given to the nodes after MQTT In. Taken: every node took it.

'The node is started again' means a deploy, an enable, or the server starting a node that crashed; the same words are used in the tables.

Code references are methods of `MqttShared.Connection` (`src/main/java/com/modcron/nodes/standard/MqttShared.java`).

## What MQTT In keeps

Everything but the QoS 2 files is kept per `Connection` (one per broker service and client id). When the node is started again, a new one begins empty.

- **taken, not acknowledged** (`takenNotAcked`): ids of messages every node took whose acknowledgement could not be queued, because the connection was ending or lost. Forgotten when the next connect finds no session (`forgetUnlessSessionPresent`).
- **acknowledged on this connection** (`ackedAgain`): QoS 1 ids whose acknowledgement was queued, with the connection (generation) it was queued on. Only for messages every node took; a dropped message leaves no record.
- **Paho's QoS 2 store**: the Paho client (1.2.5) keeps in memory a QoS 2 message from its PUBLISH, which it answers with PUBREC itself, until our PUBCOMP. It hands the message to MQTT In only at the broker's PUBREL. The store lives as long as the client, across connections, and ends when the node stops.

- **QoS 2 files** (`MqttQos2Store`): each QoS 2 message is also written to disk, before its PUBREC is sent, and its file is deleted once every node took it. The files keep what the node has not handed to the flow yet; what the flow has taken is the server's to keep. The file goes just before the PUBCOMP is sent, not after it: if the PUBCOMP is lost and the server restarts, the PUBREL that comes again finds no file and is answered with PUBCOMP, so the message is not handed over twice. The files outlive the client and the server. Paho is never given the files of an earlier client, because it would read them all into memory at once. When a PUBREL comes for a message that only a file has, `releasedOnDisk` takes it instead of Paho, and the message is read once there is room for it (`MqttQos2Restore`). Until then it is not answered.

The signals MQTT In can use:
- the **DUP** flag;
- the **generation**: a number for each connection made, raised in the connect loop;
- **session present**, from the CONNACK;
- the records above.

## QoS 1

The states:
- **Held:** arrived, not yet taken by every node.
- **Taken:** every node took it; its PUBACK could not be queued (`acknowledge`, recorded in "taken, not acknowledged").
- **Acknowledged:** its PUBACK was queued on connection N (`acknowledge`, recorded in "acknowledged on this connection").
- **Dropped:** no room for it in the server's connections memory (clean session only). Its PUBACK is queued and nothing is recorded (`arrived`, then `acknowledge` with taken false).
- **Forgotten:** no record.

| State | Connection made again (session kept) | Node started again | Closed for a message not read | Sent again on the same connection (DUP) | Id used again for a new message |
|---|---|---|---|---|---|
| **Held** | No longer handed over (`deliver` sees it stale), and taken out of the line (`lostFor`). The copy on the next connection is handed over. The one being handed over when the connection ends is acknowledged on the next connection once taken (`arrived`, `ackOn`). Right. | Nothing kept; the broker sends it again and it is handed over once. Right. | As "connection made again". Right. | Not handed over again while held; the held one is acknowledged when taken (`arrived`). Right. | Not allowed before our PUBACK. |
| **Taken** | The copy (DUP, session present, id in "taken, not acknowledged") is acknowledged and not handed over (`arrived`, `ackAgain`). With no session, the record is forgotten (`forgetUnlessSessionPresent`). Right. | The record is gone; the broker sends the message again, and it is **taken twice**. Right by the rule. | The acknowledgement is not queued once the close has begun (`acknowledge`, `ending`): recorded, then as "connection made again". Right. | Does not happen: no PUBACK was queued. | A first send (no DUP) with that id clears the record and is handed over (`arrived`). Right. |
| **Acknowledged** | A copy with that id on a later connection clears the record and **is handed over** (`arrived`). If our PUBACK was lost, the message is taken twice. If the broker had it and this is a new message whose first send was lost with the connection, handing it over is right. The packet does not say which, so MQTT In hands over. Right by the rule. | The record is gone; the broker sends it again only if our PUBACK was lost, and then it is **taken twice**. Right by the rule. | The PUBACK was queued just before MQTT In closed the connection for a message it had no room to read, and was lost with that close. The copy on the next connection is handed over, so it is **taken twice**. Right by the rule. | The broker sends it again before it read our PUBACK (some brokers resend on a timer): acknowledged again, not handed over (`arrived`). A record made before the connect returned is kept by that connect (`forgetUnlessSessionPresent`). Right. | On the same connection a new message with that id comes without DUP (nothing is lost on one connection): the record is cleared and the message handed over (`arrived`). One used again behind a message not read, sent with DUP on the next connection: as "connection made again", handed over. Right. |
| **Dropped** | Clean session only: nothing is sent again. Right. | — | — | The copy is handed over when there is room: no record says it was taken. Right. | Handed over. Right. |
| **Forgotten** | — | — | — | A copy of a forgotten id is handed over (taken twice at worst). Right. | Handed over. Right. |

## QoS 2

Paho hands a QoS 2 message to MQTT In only at the broker's PUBREL, from its own store. A PUBREL whose id is neither in the store nor in a file is answered with PUBCOMP, and nothing is handed over. With a kept session every QoS 2 message counts as possibly sent again, so only "taken, not acknowledged" can match it. QoS 2 ids get no "acknowledged on this connection" record.

The states:
- **Received:** Paho stored it and sent PUBREC; no PUBREL yet.
- **Held:** the PUBREL came, and MQTT In holds it.
- **Taken:** its PUBCOMP could not be queued (recorded in "taken, not acknowledged").
- **Completed:** its PUBCOMP was queued.
- **Forgotten:** no record.

| State | Connection made again (session kept) | Node started again | Closed for a message not read | Sent again on the same connection | Id used again for a new message |
|---|---|---|---|---|---|
| **Received** | The client keeps its store; the PUBREL hands it over. Right. | The file is there: at the PUBREL the message is handed over from it, and completed once taken. Right. If the file could not be written (a full disk), or a power cut lost it, the message is **lost**. | The check before a message is read decides before its body is read; a message not read gets no PUBREC, and the broker sends its PUBLISH again. One already received: as "connection made again". Right. | A PUBLISH with the same id before the PUBREL is the same message (MQTT 3.1.1, 4.3.3); handed over once. Right. | Not allowed before our PUBCOMP. |
| **Held** | Taken out of the line (`lostFor`). The PUBREL sent again hands it over from Paho's store. The one being handed over is completed on the next connection (`arrived`, `ackOn`). Right. | As "Received". | As "connection made again". Right. | A PUBREL again: Paho hands it over again, and it matches the held one (`arrived`). Handed over once. Right. | Not allowed. |
| **Taken** | The PUBREL sent again is matched in "taken, not acknowledged": completed, not handed over (`arrived`, `ackAgain`). Right. | The file was deleted when the message was taken; the PUBREL is answered with PUBCOMP. Handed over once. Right. (The server ended by force between the two: **taken twice**.) | Recorded (`acknowledge`), then as "connection made again". Right. | Does not happen. | Not allowed. |
| **Completed** | A PUBREL again (our PUBCOMP lost) finds no message in the store: PUBCOMP, nothing handed over. Right. | The same. Right. | The same. Right. | The same. Right. | A new PUBLISH with that id, then its PUBREL, is handed over: no record holds QoS 2 ids. Right. |

## When the broker may use an id again, and how MQTT In tells

- **QoS 1:** the broker may use an id again once it has our PUBACK.
  - **On the same connection,** a new message comes without DUP, and a message sent again comes with DUP. So DUP together with "acknowledged on this connection" means sent again. MQTT In can tell.
  - **On a later connection,** a new message whose first send was lost with the connection comes with DUP, the same as a message sent again after our PUBACK was lost. Nothing in the packet tells them apart, so MQTT In hands over.
  - The check before a message is read knows the id of a message it does not read (it reads the header), but not the ids of the messages behind it, so that does not help.
- **QoS 2:** the broker may use an id again once it has our PUBCOMP.
  - A new message is a new PUBLISH and then a PUBREL. A message sent again after our PUBCOMP is only a PUBREL, which Paho answers without handing anything over. Paho's store tells them apart, on any connection of the same client.

## Tests

`MqttConnectNotReadTest` unless another class is named.

**QoS 1:**
- **Held, connection made again:**
  - `aMessageSentAgainWhileStillBeingTakenIsAcknowledgedOnTheNewConnection`
  - `aMessageSentAgainAndNotTakenOnThatConnectionIsNotAcknowledgedThere`
  - `aMessageOfAConnectionBeforeIsNotAcknowledgedOnTheNextOne`
- **Held, node started again:** none.
- **Held, closed for a message not read:**
  - `MqttNotReadLossTest.notReadForWantOfRoomStillLetsEveryMessageThrough`
  - `MqttNotReadLossTest.notReadForWantOfRoomHandsNothingOverTwice`
- **Held, sent again on the same connection:**
  - `aMessageSentAgainTwiceWhileStillBeingTakenIsHandedOverOnce`
  - `aLargeMessageSentAgainWhileStillBeingTakenGivesTheSecondCopysRoomBack`
- **Taken, connection made again:**
  - `aTakenMessageWhoseAcknowledgementFailedIsAcknowledgedWhenSentAgain`
  - `anAcknowledgementQueuedAsTheConnectionIsLostLeavesTheNextConnectWritten`
  - `aMessageSentAgainAndMatchedWhileNotConnectedIsRememberedNotQueued`
  - `aMessageSentAgainWhoseAcknowledgementFailedIsRememberedAgain`
  - `aSessionTheBrokerNoLongerHadForgetsWhatWasTakenOnIt`
- **Taken, node started again:**
  - `MqttWithoutLossTest.aStopBetweenEmitAndAcknowledgementGetsTheMessageAgain` (taken twice)
  - `MqttSubscribeNoAnswerTest.aMessageBeingTakenWhenTheSubscriptionGetsNoAnswerIsTakenOnce` (no start again for a subscription with no answer)
- **Taken, closed for a message not read:**
  - `noAcknowledgementIsQueuedOnceTheCloseForAMessageNotReadHasBegun`
  - `aMessageSentAgainOnceTheCloseForAMessageNotReadHasBegunIsNotAcknowledgedThere`
- **Taken, id used again:** `aNewMessageWithAnIdLeftFromBeforeIsHandedOverAndTheIdForgotten`
- **Acknowledged, sent again on the same connection:**
  - `aCopySentAgainOnTheSameConnectionRightAfterOurAcknowledgementIsNotTakenAgain` (kept and clean session)
  - `aMessageTakenAndSentAgainWithDupIsHandedOverOnceAndAcknowledged`
  - `aMessageSentAgainTwiceOnOneConnectionIsHandedOverOnce`
- **Acknowledged, connection made again or closed for a message not read:**
  - `aMessageWhosePubackWasLostWithACloseIsHandedOverAgainAndAcknowledged` (taken twice)
  - `anIdMatchedOnOneConnectionAndUsedForANewMessageLaterIsHandedOver`
- **Acknowledged, node started again:** none.
- **Acknowledged, id used again:**
  - `aNewMessageWithTheSameIdAfterOurAcknowledgementIsHandedOver`
  - `aMessageNotReadWhoseIdTheBrokerUsedAgainIsHandedOverWhenItComesAgain`
- **Dropped (clean session):**
  - `aCopyOfAMessageDroppedForWantOfRoomIsHandedOverWhenThereIsRoom`
- **Not read for want of room (kept session):**
  - `aSmallMessageNotReadForWantOfRoomIsHandedOverOnceThereIsRoom`
- **Forgotten, sent again:**
  - `aMessageWithTheDupFlagWithoutTheSessionIsHandedOver`
  - `withACleanSessionAMessageWithTheDupFlagIsHandedOver`

**QoS 2:**
- **Held, connection made again:** `aQos2MessageTakenAfterItsConnectionWasLostIsNotHandedOverAgainAtThePubrel`
- **Taken, connection made again:** `aQos2MessageWhosePubcompWasLostIsHandedOverOnceAndItsIdIsFreeAgain`
- **Completed, id used again:** `aNewQos2MessageWithTheIdOfOneCompletedOnTheSameConnectionIsHandedOver`
- **Received or held, node started again:** `MqttQos2RestartTest`; more messages than there is room for, a file cut short, a full disk: `MqttQos2StoreTest`
- **Taken, node started again:** `MqttQos2StoreTest.aMessageTakenWhoseAcknowledgementWasLostIsNotHandedOverAfterARestart`
- **Received, sent again on the same connection:** none (Paho's own behaviour).
- **Completed, PUBREL again:** none.

## What is not exact

Where MQTT In can tell a message sent again from a new one, every case is right with the records as they are: QoS 1 on the same connection, and QoS 2 through Paho's store. "Acknowledged on this connection" is kept per connection and for QoS 1 only. It is made only for messages taken and acknowledged, and it is dropped at the first match on a later connection.

**The broker no longer has the session.** No PUBREL comes for the QoS 2 messages it had released to us. They are handed over once from their files, under names of their own, since the broker may use their ids for new messages. One that was being handed over as the session went may be taken twice.

**A message on disk may wait.** It is handed over once the server's connections memory has room for it. While messages waiting for the flow hold that room, no new one is read, so it gets the room soon. Room held by new QoS 2 messages that wait for their PUBREL does not stop the reading, since those PUBRELs would not be read either. So with more of them in flight than that memory holds, a large message on disk may wait longer. Measured with 8,000 bytes of memory, two messages of 5,000 bytes on disk and new ones of 1,000 bytes: up to 0.1 seconds with 2 to 8 new ones in flight and 2.3 seconds with 10, and once 15 seconds with 7. In the runs that counted them, all 16 messages on disk and all 826 new ones were handed over once.

Two kinds of case are not exact:
1. **QoS 1, a copy on a later connection after our acknowledgement.** MQTT 3.1.1 gives no signal to tell a message sent again from a new one, so it is handed over and may be taken twice.
2. **The node started again.** Every record ends with the old connection:
   - At QoS 1 a message the broker sends again is taken twice.
   - At QoS 2 a message received or held, but not yet taken, is handed over from its file. It is lost only if the file was not written or a power cut lost it.
