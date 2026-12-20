/*******************************************************************************
 * Copyright (c) 2009, 2014 IBM Corp.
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
 * Modified by Modcron (still under EPL-2.0 / EDL-1.0 as above). Original:
 * https://github.com/eclipse-paho/paho.mqtt.java/blob/v1.2.5/org.eclipse.paho.client.mqttv3/src/main/java/org/eclipse/paho/client/mqttv3/internal/wire/MqttInputStream.java
 * Change: a PUBLISH is read in parts: its topic and message id into a small array, then its
 * payload straight into an array of its own, handed to MqttPublish without a copy, so a received
 * message is held once (not as the whole packet, a copy of its body and a copy of the payload).
 * Every other packet is read as before, and no packet array is kept once it is decoded. A read
 * cut short by the socket's timeout goes on where it stopped, as before.
 */
package org.eclipse.paho.client.mqttv3.internal.wire;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketTimeoutException;

import org.eclipse.paho.client.mqttv3.MqttException;
import org.eclipse.paho.client.mqttv3.internal.ClientState;
import org.eclipse.paho.client.mqttv3.internal.ExceptionHelper;
import org.eclipse.paho.client.mqttv3.logging.Logger;
import org.eclipse.paho.client.mqttv3.logging.LoggerFactory;


/**
 * An <code>MqttInputStream</code> lets applications read instances of
 * <code>MqttWireMessage</code>. 
 */
public class MqttInputStream extends InputStream {
	private final String CLASS_NAME = MqttInputStream.class.getName();
	private final Logger log = LoggerFactory.getLogger(LoggerFactory.MQTT_CLIENT_MSG_CAT, CLASS_NAME);

	private ClientState clientState = null;
	private DataInputStream in;	
	private ByteArrayOutputStream bais;
	private int remLen;
	private int packetLen;
	private byte[] packet;

	// Modcron: the PUBLISH being read in parts (see readPublish), or not (publishInfo < 0)
	private int publishInfo = -1;
	private byte[] publishHead;    // the topic's length, the topic and the message id
	private int publishHeadRead;
	private byte[] publishPayload;
	private int publishPayloadRead;

	public MqttInputStream(ClientState clientState, InputStream in) {
		this.clientState = clientState;
		this.in = new DataInputStream(in);		
		this.bais = new ByteArrayOutputStream();
		this.remLen = -1;
	}
	
	public int read() throws IOException {
		return in.read();
	}
	
	public int available() throws IOException {
		return in.available();
	}
	
	public void close() throws IOException {
		in.close();
	}
	
	/**
	 * Reads an <code>MqttWireMessage</code> from the stream.
	 * If the message cannot be fully read within the socket read timeout,
	 * a null message is returned and the method can be called again until
	 * the message is fully read.
	 * @return The {@link MqttWireMessage}
	 * @throws IOException if an exception is thrown when reading from the stream
	 * @throws MqttException if the message is invalid 
	 */
	public MqttWireMessage readMqttWireMessage() throws IOException, MqttException {
		final String methodName ="readMqttWireMessage";
		
		MqttWireMessage message = null;
		try {
			// read header
			if (remLen < 0) {
				// Assume we can read the whole header at once.
				// The header is very small so it's likely we
				// are able to read it fully or not at all.
				// This keeps the parser lean since we don't
				// need to cope with a partial header.
				// Should we lose synch with the stream,
				// the keepalive mechanism would kick in
				// closing the connection.
				bais.reset();
				
				byte first = in.readByte();
				clientState.notifyReceivedBytes(1);

				byte type = (byte) ((first >>> 4) & 0x0F);
				if ((type < MqttWireMessage.MESSAGE_TYPE_CONNECT) ||
						(type > MqttWireMessage.MESSAGE_TYPE_DISCONNECT)) {
					// Invalid MQTT message type...
					throw ExceptionHelper.createMqttException(MqttException.REASON_CODE_INVALID_MESSAGE);
				}
				remLen = MqttWireMessage.readMBI(in).getValue();
				if (type == MqttWireMessage.MESSAGE_TYPE_PUBLISH) {
					// Modcron: read in parts by readPublish, no packet array
					publishInfo = first & 0x0F;
					publishHead = null;
					publishHeadRead = 0;
					publishPayload = null;
					publishPayloadRead = 0;
				} else {
					bais.write(first);
					// bit silly, we decode it then encode it
					bais.write(MqttWireMessage.encodeMBI(remLen));
					packet = new byte[(int)(bais.size()+remLen)];
					packetLen = 0;
				}
			}
			
			// read remaining packet
			if (remLen >= 0) {
				if (publishInfo >= 0) {
					// Modcron: a PUBLISH, in parts (can be read with timeouts too)
					message = readPublish();
					remLen = -1;
					publishInfo = -1;
					publishHead = null;
					publishPayload = null;
				} else {
				// the remaining packet can be read with timeouts
				readFully();

				// reset packet parsing state 
				remLen = -1;
				
				byte[] header = bais.toByteArray();
				System.arraycopy(header,0,packet,0, header.length);
				message = MqttWireMessage.createWireMessage(packet);
				packet = null; // Modcron: not kept once decoded
				}
				// @TRACE 301= received {0} 
				log.fine(CLASS_NAME, methodName, "301",new Object[] {message});
			}
		} catch (SocketTimeoutException e) {
			// ignore socket read timeout
		}
		
		return message;
	}
	
	/**
	 * Modcron: reads the rest of a PUBLISH: the topic's length (2 bytes), then the topic and, at
	 * QoS 1 or 2, the message id, into a small array, then the payload into an array of its own.
	 * A socket timeout leaves the parts read so far in the fields, and the next call goes on from
	 * there.
	 */
	private MqttWireMessage readPublish() throws IOException, MqttException {
		int qos = (publishInfo >> 1) & 0x03;
		if (remLen < 2) {
			throw ExceptionHelper.createMqttException(MqttException.REASON_CODE_INVALID_MESSAGE);
		}
		if (publishHead == null) {
			publishHead = new byte[2];
		}
		if (publishHead.length == 2) {
			readHead(2);
			int topicLength = ((publishHead[0] & 0xFF) << 8) | (publishHead[1] & 0xFF);
			int head = 2 + topicLength + (qos > 0 ? 2 : 0);
			if (head > remLen) {
				throw ExceptionHelper.createMqttException(MqttException.REASON_CODE_INVALID_MESSAGE);
			}
			byte[] grown = new byte[head];
			grown[0] = publishHead[0];
			grown[1] = publishHead[1];
			publishHead = grown;
		}
		readHead(publishHead.length);
		if (publishPayload == null) {
			publishPayload = new byte[remLen - publishHead.length];
		}
		while (publishPayloadRead < publishPayload.length) {
			int count = in.read(publishPayload, publishPayloadRead, publishPayload.length - publishPayloadRead);
			if (count < 0) {
				throw new EOFException();
			}
			clientState.notifyReceivedBytes(count);
			publishPayloadRead += count;
		}
		DataInputStream head = new DataInputStream(new java.io.ByteArrayInputStream(publishHead));
		String topic = MqttWireMessage.decodeUTF8(head);
		int id = qos > 0 ? head.readUnsignedShort() : 0;
		return new MqttPublish((byte) publishInfo, topic, id, publishPayload);
	}

	/** Modcron: reads publishHead up to upTo bytes, keeping its progress in publishHeadRead. */
	private void readHead(int upTo) throws IOException {
		while (publishHeadRead < upTo) {
			int count = in.read(publishHead, publishHeadRead, upTo - publishHeadRead);
			if (count < 0) {
				throw new EOFException();
			}
			clientState.notifyReceivedBytes(count);
			publishHeadRead += count;
		}
	}

    private void readFully() throws IOException {
    	int off = bais.size() + (int) packetLen;
    	int len = (int) (remLen - packetLen);
    	if (len < 0)
    		throw new IndexOutOfBoundsException();
    	int n = 0;
    	while (n < len) {
    		int count = -1;
    		try {
    			count = in.read(packet, off + n, len - n);
    		} catch (SocketTimeoutException e) {
    			// remember the packet read so far 
    			packetLen += n;
    			throw e;
    		}
    		

    		if (count < 0) {
    			throw new EOFException();
    		}
    		clientState.notifyReceivedBytes(count);
    		n += count;
    	}
    }
}
