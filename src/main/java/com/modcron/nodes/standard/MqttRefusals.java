// SPDX-License-Identifier: Apache-2.0
package com.modcron.nodes.standard;

import org.eclipse.paho.client.mqttv3.MqttConnectOptions;
import org.eclipse.paho.client.mqttv3.MqttException;

/**
 * What a broker's refusals of one connection come to. A refused sign-in is tried {@link
 * #GIVE_UP_AFTER} times and then no more: trying again can lock the account. Any other refusal is
 * tried for ever, slowly: it ends once the service or the broker is changed.
 *
 * <p>Left to itself Paho makes two connects of each: after any failure at MQTT 3.1.1 it signs in
 * once more at 3.1, and only that second answer is seen. So a refused password would count half,
 * and one refused at 3.1.1 by a broker without 3.1 would read as a refused protocol version and be
 * tried for ever. After a refusal the next connect is therefore made at 3.1.1 only.
 *
 * <p>Used by the connection's own thread only.
 */
final class MqttRefusals {

  /** How many refused sign-ins in a row stop the connection. */
  static final int GIVE_UP_AFTER = 5;

  /**
   * The seconds to wait after the first, second … refused sign-in. The last wait alone is five and a
   * half minutes: a broker that refuses while it starts, or a password corrected meanwhile, is met
   * by a try before the last one is spent, however many of them one connect has cost.
   */
  private static final int[] SIGN_IN_WAITS = {1, 2, 30, 330};

  enum Kind {
    /** The user name or password is refused, or the user may not connect. */
    SIGN_IN,
    /** The client id or the protocol version is refused: somebody has to change something. */
    MUST_CHANGE,
    /** Not a refusal. */
    NONE,
    /** The answer may hide another: connect again at once. */
    ASK_AGAIN
  }

  private int signIns;
  private boolean only311;

  /** Whether the connect before may have had a sign-in refused that was not seen. */
  private boolean unseen;

  private boolean askedAgain;

  /** The version to connect with: {@link MqttConnectOptions#setMqttVersion}. */
  int version() {
    return only311
        ? MqttConnectOptions.MQTT_VERSION_3_1_1
        : MqttConnectOptions.MQTT_VERSION_DEFAULT;
  }

  /** Connected, or a node was started again: counts from none. */
  void clear() {
    signIns = 0;
    only311 = false;
    unseen = false;
    askedAgain = false;
  }

  /** Whether a sign-in was refused since the last connection or start. */
  boolean signInRefused() {
    return signIns > 0;
  }

  /** The seconds to wait before the next sign-in, after one that was refused. */
  int signInWaitSeconds() {
    return SIGN_IN_WAITS[Math.clamp(signIns, 1, SIGN_IN_WAITS.length) - 1];
  }

  /** Whether the sign-in has been refused too often to try again. */
  boolean givenUp() {
    return signIns >= GIVE_UP_AFTER;
  }

  /** What a connect that failed for this reason was. An outage does not start the count again. */
  Kind failed(int reason) {
    boolean both = !only311;
    boolean again = askedAgain;
    askedAgain = false;
    switch (reason) {
      case MqttException.REASON_CODE_FAILED_AUTHENTICATION,
          MqttException.REASON_CODE_NOT_AUTHORIZED -> {
        signIns += both || unseen ? 2 : 1;
        unseen = false;
        only311 = true;
        return Kind.SIGN_IN;
      }
      case MqttException.REASON_CODE_INVALID_PROTOCOL_VERSION,
          MqttException.REASON_CODE_INVALID_CLIENT_ID -> {
        boolean version = reason == MqttException.REASON_CODE_INVALID_PROTOCOL_VERSION;
        unseen = both;
        // a broker without 3.1.1 is asked at both again
        only311 = both || !version;
        if (!again && (both || version && signIns > 0)) {
          askedAgain = true;
          return Kind.ASK_AGAIN;
        }
        return Kind.MUST_CHANGE;
      }
      case MqttException.REASON_CODE_CONNECTION_LOST -> {
        // some brokers close the connection on a version they do not have
        unseen |= both;
        only311 = both || signIns > 0;
        return Kind.NONE;
      }
      default -> {
        only311 = signIns > 0;
        return Kind.NONE;
      }
    }
  }
}
