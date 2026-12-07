// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.paho.client.mqttv3.MqttAsyncClient;
import org.eclipse.paho.client.mqttv3.MqttPingSender;
import org.eclipse.paho.client.mqttv3.internal.ClientState;
import org.eclipse.paho.client.mqttv3.internal.CommsCallback;
import org.eclipse.paho.client.mqttv3.internal.CommsReceiver;
import org.eclipse.paho.client.mqttv3.internal.CommsSender;
import org.eclipse.paho.client.mqttv3.internal.NetworkModule;

/**
 * Ends what a Paho 1.2.5 client still runs after it was closed: its sender ("MQTT Snd"), callback
 * ("MQTT Call") and receiver ("MQTT Rec") threads, its keep-alive timer ("MQTT Ping") and its
 * socket.
 *
 * <p>Paho stops them in one place, {@code ClientComms.shutdownConnection}, which runs at most once
 * and returns at once when a {@code close()} came while a disconnect was still on its way ({@code
 * closePending}): the client is then closed with all of them running, and nothing stops them
 * later. The receiver ends by itself at its next read timeout; the sender, the callback and the
 * timer wait for work for good. So the parts are read from the client just before it is closed
 * (close forgets them) and ended after it, each with Paho's own non-waiting {@code stop()}, an
 * interrupt and a bounded join.
 *
 * <p>Read through reflection (Paho keeps them private): with another Paho there is nothing to read,
 * and the client's close is all there is, as before.
 */
final class PahoTeardown {
  private PahoTeardown() {}

  /** A client's parts, read before it is closed; {@link #NONE} if they cannot be read. */
  record Parts(
      CommsReceiver receiver,
      CommsSender sender,
      CommsCallback callback,
      MqttPingSender ping,
      NetworkModule network,
      ClientState state) {}

  static final Parts NONE = new Parts(null, null, null, null, null, null);

  /** Reads the client's current parts (a connect makes a new receiver and sender each time). */
  static Parts of(MqttAsyncClient client) {
    try {
      Object comms = field(MqttAsyncClient.class, "comms").get(client);
      if (comms == null) {
        return NONE;
      }
      Class<?> cc = comms.getClass();
      NetworkModule network = null;
      NetworkModule[] modules =
          (NetworkModule[]) cc.getMethod("getNetworkModules").invoke(comms);
      int index = (int) cc.getMethod("getNetworkModuleIndex").invoke(comms);
      if (modules != null && index >= 0 && index < modules.length) {
        network = modules[index];
      }
      return new Parts(
          (CommsReceiver) field(cc, "receiver").get(comms),
          (CommsSender) field(cc, "sender").get(comms),
          (CommsCallback) field(cc, "callback").get(comms),
          (MqttPingSender) field(cc, "pingSender").get(comms),
          network,
          (ClientState) cc.getMethod("getClientState").invoke(comms));
    } catch (ReflectiveOperationException | RuntimeException e) {
      return NONE;
    }
  }

  /**
   * Ends the parts' threads and timer, waiting at most {@code millis} for the threads: the kinds
   * still alive after that ("Snd", "Call", "Rec"), none when all ended. Costs nothing when Paho's
   * own close has already ended them. Holds under an interrupt, which is kept for the caller.
   */
  static List<String> end(Parts parts, long millis) {
    boolean interrupted = Thread.interrupted();
    try {
      Thread snd = thread(parts.sender(), "sendThread");
      Thread call = thread(parts.callback(), "callbackThread");
      Thread rec = thread(parts.receiver(), "recThread");
      // the timer first: a ping it starts now would only wake the sender again
      if (parts.ping() != null) {
        quietly(parts.ping()::stop); // Timer.cancel(): its thread ends after the task in hand
      }
      if (!alive(snd) && !alive(call) && !alive(rec)) {
        return List.of(); // Paho's own close ended them (the usual case)
      }
      // the client's state as Paho's skipped shutdown leaves it: not connected, so the sender,
      // woken, finds no work and ends (while it counts as connected it waits for work for good)
      if (parts.state() != null) quietly(() -> parts.state().disconnected(null));
      // Paho's stop() of each sets it to stop and wakes it; with its target set, none of them
      // waits for its thread
      if (parts.callback() != null) quietly(parts.callback()::stop);
      if (parts.receiver() != null) quietly(parts.receiver()::stop);
      if (parts.sender() != null) quietly(parts.sender()::stop);
      // the socket: a receiver in a read and a sender in a write end on it, and it is not left
      // open (Paho closes it in the shutdown that was skipped)
      if (parts.network() != null) {
        quietly(
            () -> {
              try {
                parts.network().stop();
              } catch (java.io.IOException e) {
                // closing anyway
              }
            });
      }
      long end = System.nanoTime() + millis * 1_000_000;
      List<String> left = new ArrayList<>();
      for (var t : List.of(new Kind("Snd", snd), new Kind("Call", call), new Kind("Rec", rec))) {
        if (!alive(t.thread())) continue;
        // a sender or callback waiting for work takes an interrupt as a wake-up and then sees its
        // stop (the sender: its closed client has no work queue any more)
        t.thread().interrupt();
        long left0 = Math.max(0, (end - System.nanoTime()) / 1_000_000);
        if (left0 > 0) {
          try {
            t.thread().join(left0);
          } catch (InterruptedException e) {
            interrupted = true;
          }
        }
        if (t.thread().isAlive()) left.add(t.kind());
      }
      return left;
    } finally {
      if (interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private record Kind(String kind, Thread thread) {}

  private static boolean alive(Thread t) {
    return t != null && t.isAlive() && t != Thread.currentThread();
  }

  private static Thread thread(Object part, String name) {
    if (part == null) {
      return null;
    }
    try {
      return (Thread) field(part.getClass(), name).get(part);
    } catch (ReflectiveOperationException | RuntimeException e) {
      return null;
    }
  }

  private static Field field(Class<?> c, String name) throws NoSuchFieldException {
    Field f = c.getDeclaredField(name);
    f.setAccessible(true);
    return f;
  }

  private static void quietly(Runnable r) {
    try {
      r.run();
    } catch (RuntimeException e) {
      // a part of a closed client: nothing more to do with it
    }
  }
}
