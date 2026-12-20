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
 *    James Sutton - Bug 459142 - WebSocket support for the Java client.
 *
 * Modified by Modcron (still under EPL-2.0 / EDL-1.0 as above). Original:
 * https://github.com/eclipse-paho/paho.mqtt.java/blob/v1.2.5/org.eclipse.paho.client.mqttv3/src/main/java/org/eclipse/paho/client/mqttv3/internal/websocket/WebSocketReceiver.java
 * Change: a binary frame's payload is passed on to the MQTT reader in pieces as it arrives, instead
 * of being read whole into one array first (WebSocketFrame(InputStream)); the frame header is read
 * here, with the 64-bit length read as one. Opcodes are handled as before: binary passed on, close
 * ends the connection, any other refused.
 */
package org.eclipse.paho.client.mqttv3.internal.websocket;

import java.io.IOException;
import java.io.InputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.net.SocketTimeoutException;

import org.eclipse.paho.client.mqttv3.logging.Logger;
import org.eclipse.paho.client.mqttv3.logging.LoggerFactory;

public class WebSocketReceiver implements Runnable{

	private static final String CLASS_NAME = WebSocketReceiver.class.getName();
	private Logger log = LoggerFactory.getLogger(LoggerFactory.MQTT_CLIENT_MSG_CAT, CLASS_NAME);

	private boolean running = false;
	private boolean stopping = false;
	private final Object lifecycle = new Object();
	private InputStream input;
	private Thread receiverThread = null;
	private volatile boolean receiving;
	private PipedOutputStream pipedOutputStream;

	public WebSocketReceiver(InputStream input, PipedInputStream pipedInputStream) throws IOException{
		this.input = input;
		this.pipedOutputStream = new PipedOutputStream();
		pipedInputStream.connect(pipedOutputStream);
	}

	/**
	 * Starts up the WebSocketReceiver's thread
	 * @param threadName The name of the thread
	 */
	public void start(String threadName){
		final String methodName = "start";
		//@TRACE 855=starting
		log.fine(CLASS_NAME, methodName, "855");
		synchronized (lifecycle) {
			if(!running) {
				running = true;
				receiverThread = new Thread(this, threadName);
				receiverThread.start();
			}
		}
	}

	/**
	 * Stops this WebSocketReceiver's thread.
	 * This call will block.
	 */
	public void stop() {
		final String methodName = "stop";
		stopping = true;
        boolean closed = false;
		synchronized (lifecycle) {
			//@TRACE 850=stopping
			log.fine(CLASS_NAME,methodName, "850");
			if(running) {
				running = false;
				receiving = false;
                closed = true;
				closeOutputStream();

			}
		}
		if(closed && !Thread.currentThread().equals(receiverThread) && (receiverThread != null)) {
			try {
				// Wait for the thread to finish
		        //This must not happen in the synchronized block, otherwise we can deadlock ourselves!
				receiverThread.join();
			} catch (InterruptedException ex) {
				// Interrupted Exception
			}
		}
		receiverThread = null;
		//@TRACE 851=stopped
		log.fine(CLASS_NAME, methodName, "851");
	}

	public void run() {
		final String methodName = "run";

		while (running && (input != null)) {
			try {
				//@TRACE 852=network read message
				log.fine(CLASS_NAME, methodName, "852");
				receiving = input.available() > 0;
				// Modcron: the frame's payload is passed on in pieces, never held whole: the MQTT
				// reader decides on each packet from its own header
				if (!passFrameOn()) {
					if(!stopping){
						throw new IOException("Server sent a WebSocket Frame with the Stop OpCode");
					}
				}

				receiving = false;
			} catch (SocketTimeoutException ex) {
				// Ignore SocketTimeoutException 
			} catch (IOException ex) {
				// Exception occurred whilst reading the stream.
				this.stop();
			}
		}
	}

	// Modcron: the most bytes of a payload passed on at once
	private static final int PIECE = 8 * 1024;

	/**
	 * Modcron: reads one frame from the socket and passes a binary frame's payload on to the pipe in
	 * pieces, unmasked; as WebSocketFrame(InputStream) did for opcodes 2 (binary) and 8 (close), and
	 * any other opcode refused.
	 *
	 * @return false for a close frame
	 */
	private boolean passFrameOn() throws IOException {
		int first = input.read();
		if (first < 0) {
			throw new java.io.EOFException("The WebSocket connection ended");
		}
		int opcode = first & 0x0F;
		if (opcode == 8) {
			return false;
		}
		if (opcode != 2) {
			throw new IOException("Invalid Frame: Opcode: " + opcode);
		}
		int second = readByte();
		boolean masked = (second & 0x80) != 0;
		long length = second & 0x7F;
		int extra = length == 0x7F ? 8 : length == 0x7E ? 2 : 0;
		if (extra > 0) {
			length = 0;
			for (int i = 0; i < extra; i++) {
				length = (length << 8) | readByte();
			}
			if (length < 0) {
				throw new IOException("Invalid Frame: a payload length past 2^63 bytes");
			}
		}
		byte[] mask = null;
		if (masked) {
			mask = new byte[4];
			for (int i = 0; i < 4; i++) {
				mask[i] = (byte) readByte();
			}
		}
		byte[] piece = new byte[(int) Math.min(PIECE, Math.max(1, length))];
		long done = 0;
		while (done < length) {
			int n = input.read(piece, 0, (int) Math.min(piece.length, length - done));
			if (n < 0) {
				throw new java.io.EOFException("The WebSocket connection ended within a frame");
			}
			if (mask != null) {
				for (int i = 0; i < n; i++) {
					piece[i] ^= mask[(int) ((done + i) & 3)];
				}
			}
			pipedOutputStream.write(piece, 0, n);
			done += n;
		}
		pipedOutputStream.flush();
		return true;
	}

	private int readByte() throws IOException {
		int b = input.read();
		if (b < 0) {
			throw new java.io.EOFException("The WebSocket connection ended within a frame header");
		}
		return b;
	}

	private void closeOutputStream(){
		try {
			pipedOutputStream.close();
		} catch (IOException e) {
		}
	}


	public boolean isRunning() {
		return running;
	}

	/**
	 * Returns the receiving state.
	 *
	 * @return true if the receiver is receiving data, false otherwise.
	 */
	public boolean isReceiving(){
		return receiving;
	}

}
