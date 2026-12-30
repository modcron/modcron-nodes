/*******************************************************************************
 * Copyright (c) 2009, 2018 IBM Corp.
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0
 * and the Eclipse Distribution License is available at
 *   https://www.eclipse.org/org/documents/edl-v10.php
 *
 * Contributors:
 *    Dave Locke - initial API and implementation and/or initial documentation
 *
 * Modified by Modcron on 2026-12-06 (still under EPL-2.0 / EDL-1.0 as above). Original:
 * https://github.com/eclipse-paho/paho.mqtt.java/blob/v1.2.5/org.eclipse.paho.client.mqttv3/src/main/java/org/eclipse/paho/client/mqttv3/internal/CommsReceiver.java
 * Change: start() no longer waits for ever when the thread it started has already run and ended
 * (a field `ended`, set when run() ends, also ends start()'s wait); Paho issue #850:
 * https://github.com/eclipse-paho/paho.mqtt.java/issues/850
 *
 * Modified by Modcron (still under EPL-2.0 / EDL-1.0 as above).
 * Change: the socket stream is read through the client's read gate, if it has one
 * (com.modcron.nodes.standard.MqttReadGate): a packet's body is read only once the server has room
 * for it, and the gate is told each packet that was decoded.
 * Change: the gate is asked first about each PUBREL; one for a message kept on disk from an earlier
 * client is not passed on, so it is not answered here.
 * Change: the gate has the client acknowledge a message that it read past (one too large for the
 * server ever to hold), which the client does not see.
 * Change: the gate is told what each CONNACK says of the session, before the next packet is read.
 */
package org.eclipse.paho.client.mqttv3.internal;

import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.MqttMessage;
import org.eclipse.paho.client.mqttv3.MqttToken;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttAck;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttInputStream;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPubAck;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPubComp;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRec;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish;
import org.eclipse.paho.client.mqttv3.internal.wire.MqttWireMessage;
import org.eclipse.paho.client.mqttv3.logging.Logger;
import org.eclipse.paho.client.mqttv3.logging.LoggerFactory;

/**
 * Receives MQTT packets from the server.
 */
public class CommsReceiver implements Runnable {
	private static final String CLASS_NAME = CommsReceiver.class.getName();
	private Logger log = LoggerFactory.getLogger(LoggerFactory.MQTT_CLIENT_MSG_CAT, CLASS_NAME);

	private enum State {STOPPED, RUNNING, STARTING, RECEIVING}

	private State current_state = State.STOPPED;
	private State target_state = State.STOPPED;
	private final Object lifecycle = new Object();
	private String threadName;
	private Future<?> receiverFuture;
	// Modcron: set when the thread started by start() has ended; start() then stops waiting (Paho issue #850).
	private volatile boolean ended = false;

	
	private ClientState clientState = null;
	private ClientComms clientComms = null;
	private MqttInputStream in;
	private CommsTokenStore tokenStore = null;
	private Thread recThread	= null;
	// Modcron: room for each packet before its body is read; null reads as the original Paho does.
	private final com.modcron.nodes.standard.MqttReadGate gate;

	public CommsReceiver(ClientComms clientComms, ClientState clientState,CommsTokenStore tokenStore, InputStream in) {
		this.gate = com.modcron.nodes.standard.MqttReadGate.of(clientComms.getClient());
		this.in = new MqttInputStream(clientState, gate == null ? in : gate.watch(in, new Acknowledging()));
		this.clientComms = clientComms;
		this.clientState = clientState;
		this.tokenStore = tokenStore;
		log.setResourceName(clientComms.getClient().getClientId());
	}

	/** Modcron: queues the PUBACK or PUBREC of a message the gate read past. */
	private final class Acknowledging implements com.modcron.nodes.standard.MqttReadGate.Acknowledger {
		@Override
		public void acknowledge(int id, int qos) throws IOException {
			MqttPublish publish = new MqttPublish("", new MqttMessage());
			publish.setMessageId(id);
			try {
				clientState.send(qos == 1 ? new MqttPubAck(id) : new MqttPubRec(publish), null);
			} catch (MqttException e) {
				throw new IOException("could not acknowledge a message", e);
			}
		}

		@Override
		public boolean connected() {
			return clientComms.isConnected();
		}
	}

	/**
	 * Starts up the Receiver's thread.
	 * @param threadName the thread name.
	 * @param executorService used to execute the thread, or null
	 */
	public void start(String threadName, ExecutorService executorService) {
		this.threadName = threadName;
		final String methodName = "start";
		//@TRACE 855=starting
		log.fine(CLASS_NAME,methodName, "855");
		synchronized (lifecycle) {
			if (current_state == State.STOPPED && target_state == State.STOPPED) {
				ended = false;
				target_state = State.RUNNING;
				if (executorService == null) {
					new Thread(this).start();
				} else {
					receiverFuture = executorService.submit(this);
				}
			}
		}
		while (!isRunning() && !ended && !(receiverFuture != null && receiverFuture.isDone())) {
			try { Thread.sleep(100); } catch (Exception e) { }
		}
	}

	/**
	 * Stops the Receiver's thread.  This call will block.
	 */
	public void stop() {
		final String methodName = "stop";
		synchronized (lifecycle) {
			if (receiverFuture != null) {
				receiverFuture.cancel(true);
			}
			//@TRACE 850=stopping
			log.fine(CLASS_NAME,methodName, "850");
			if (isRunning()) {
				target_state = State.STOPPED;
			}
		}
		while (isRunning()) {
			try { Thread.sleep(100); } catch (Exception e) { }
		}
		//@TRACE 851=stopped
		log.fine(CLASS_NAME,methodName,"851");
	}

	/**
	 * Run loop to receive messages from the server.
	 */
	public void run() {
		recThread = Thread.currentThread();
		recThread.setName(threadName);
		final String methodName = "run";
		MqttToken token = null;

		synchronized (lifecycle) {
			current_state = State.RUNNING;
		}
		
		try {
			State my_target;
			synchronized (lifecycle) {
				my_target = target_state;
			}
			while (my_target == State.RUNNING && (in != null)) {
				try {
					//@TRACE 852=network read message
					log.fine(CLASS_NAME,methodName,"852");
					if (in.available() > 0) {
						synchronized (lifecycle) {
							current_state = State.RECEIVING;
						}
					}
					MqttWireMessage message = in.readMqttWireMessage();
					if (gate != null && message instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttConnack) {
						// Modcron: before the next packet is read; the connect's token knows only later
						gate.connack(((org.eclipse.paho.client.mqttv3.internal.wire.MqttConnack) message).getSessionPresent());
					}
					if (gate != null && message != null) {
						gate.decoded(message instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish
								? ((org.eclipse.paho.client.mqttv3.internal.wire.MqttPublish) message).getMessage() : null);
					}
					synchronized (lifecycle) {
						current_state = State.RUNNING;
					}

					// instanceof checks if message is null
					if (message instanceof MqttAck) {
						token = tokenStore.getToken(message);
						if (token!=null) {
							synchronized (token) {
								// Ensure the notify processing is done under a lock on the token
								// This ensures that the send processing can complete  before the
								// receive processing starts! ( request and ack and ack processing
								// can occur before request processing is complete if not!
								clientState.notifyReceivedAck((MqttAck)message);
							}
						} else if(message instanceof MqttPubRec || message instanceof MqttPubComp || message instanceof MqttPubAck) {
							//This is an ack for a message we no longer have a ticket for.
							//This probably means we already received this message and it's being send again
							//because of timeouts, crashes, disconnects, restarts etc.
							//It should be safe to ignore these unexpected messages.
							log.fine(CLASS_NAME, methodName, "857");
						} else {
							// It its an ack and there is no token then something is not right.
							// An ack should always have a token assoicated with it.
							throw new MqttException(MqttException.REASON_CODE_UNEXPECTED_ERROR);
						}
					} else {
						if (gate != null && message instanceof org.eclipse.paho.client.mqttv3.internal.wire.MqttPubRel
								&& gate.released(message.getMessageId())) {
							// Modcron: a message on disk from an earlier client; answered once it is taken.
						} else if (message != null) {
							// A new message has arrived
							clientState.notifyReceivedMsg(message);
						}  
                                                else {
                                                    // fix for bug 719
                                                    if (!clientComms.isConnected() && !clientComms.isConnecting()) {
                                                         throw new IOException("Connection is lost.");
                                                    }
                                                }
					}
				}
				catch (MqttException ex) {
					//@TRACE 856=Stopping, MQttException
					log.fine(CLASS_NAME,methodName,"856",null,ex);
					synchronized (lifecycle) {
						target_state = State.STOPPED;
					}
					// Token maybe null but that is handled in shutdown
					clientComms.shutdownConnection(token, ex);
				}
				catch (IOException ioe) {
					//@TRACE 853=Stopping due to IOException
					log.fine(CLASS_NAME,methodName,"853");
					if (target_state != State.STOPPED) {
						synchronized (lifecycle) {
							target_state = State.STOPPED;
						}
						// An EOFException could be raised if the broker processes the
						// DISCONNECT and ends the socket before we complete. As such,
						// only shutdown the connection if we're not already shutting down.
						if (!clientComms.isDisconnecting()) {
							clientComms.shutdownConnection(token, new MqttException(MqttException.REASON_CODE_CONNECTION_LOST, ioe));
						}
					}
				}
				finally {
					synchronized (lifecycle) {
						current_state = State.RUNNING;
					}
				}
				synchronized (lifecycle) {
					my_target = target_state;
				}
			} // end while
		} finally {
			synchronized (lifecycle) {
				current_state = State.STOPPED;
				ended = true;
			}
		} // end try

		recThread = null;
		//@TRACE 854=<
		log.fine(CLASS_NAME,methodName,"854");
	}

	public boolean isRunning() {
		boolean result;
		synchronized (lifecycle) {
			result = ((current_state == State.RUNNING || current_state == State.RECEIVING) && 
					target_state == State.RUNNING);
		}
		return result;
	}

	/**
	 * Returns the receiving state.
	 *
	 * @return true if the receiver is receiving data, false otherwise.
	 */
	public boolean isReceiving() {
		boolean result;
		synchronized (lifecycle) {
			result = (current_state == State.RECEIVING);
		}
		return result;
	}
}
