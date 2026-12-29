# Seven Eclipse Paho classes, modified

The standard plugin carries seven classes of the Eclipse Paho MQTT client **1.2.5** in a modified
form. They replace the originals in the plugin's jar. Everything else of Paho is used as released.

- Upstream: https://github.com/eclipse-paho/paho.mqtt.java, tag
  [`v1.2.5`](https://github.com/eclipse-paho/paho.mqtt.java/tree/v1.2.5), under
  `org.eclipse.paho.client.mqttv3/src/main/java/`.
- Licence: the Eclipse Public License 2.0 and the Eclipse Distribution License 1.0, as upstream
  (`LICENSES/EPL-2.0.txt`, `LICENSES/EDL-1.0.txt`). The upstream header is kept exactly as it is. A
  paragraph below it says what was modified.
- The sources are in this repository, under `src/main/java/org/eclipse/paho/client/mqttv3/`.

| File | What changes |
|---|---|
| `internal/CommsReceiver.java` | `start()` no longer waits for ever when the thread it started has already ended (Paho's issue 850). The socket stream is read through the client's read gate (`com.modcron.nodes.standard.MqttReadGate`), so a packet's body is read only once the server has room for it. The gate is asked first about each PUBREL: one for a QoS 2 message that MQTT In kept on disk from before a restart is not passed on, and MQTT In answers it once the flow has taken the message. The gate is told whether a CONNACK says the session is present, before the next packet is read: Paho's connect token learns it later, on another thread. |
| `internal/CommsSender.java` | `start()` no longer waits for ever when the thread it started has already ended (Paho's issue 850). |
| `internal/CommsCallback.java` | The same. |
| `internal/wire/MqttInputStream.java` | A PUBLISH is read in parts: its topic and message id into a small array, then its payload straight into an array of its own. No packet array is kept once a packet is decoded. |
| `internal/wire/MqttPublish.java` | A constructor from those parts, which takes the payload array without a copy. |
| `MqttMessage.java` | `setPayloadAsReceived` takes a received payload array without the copy `setPayload` makes. |
| `internal/websocket/WebSocketReceiver.java` | Over `ws://` and `wss://`, a WebSocket frame's payload is passed on to the MQTT reader in pieces as it arrives, instead of being read whole into one array first, so the read gate decides before a large message's body is read. |

## Why

Paho read a received message whole into one packet array, copied its body out, copied the payload
out of that, and copied the payload once more when the message took it: four times the message
held at once, before the node saw it. On a small server one large message could end the server.
Over a WebSocket, Paho first read each frame whole, which is a whole MQTT message, before the MQTT
reader saw its header, so the read gate could not decide in time. With these classes a received message is
held once, and over a WebSocket it is not read whole before the gate has decided.

## The diff

[`paho-v1.2.5.diff`](paho-v1.2.5.diff) is the whole change against the tag. To check it:

```
git clone --depth 1 --branch v1.2.5 https://github.com/eclipse-paho/paho.mqtt.java
cd paho.mqtt.java && git apply --check /path/to/paho-v1.2.5.diff
```

## How it is built

The seven classes are compiled with the plugin. When the shaded jar is made, the pom's filter leaves
Paho's own copies of these classes out, so these are the only ones in the jar.

## On a Paho upgrade

`PahoStartFixTest` holds the SHA-256 of each original class in the Paho 1.2.5 jar and fails when the
Paho in use differs. Take the files again from the new release's sources, apply the changes in the
diff again (or drop those the release makes needless), then update the test's version and hashes.
