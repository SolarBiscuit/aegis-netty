/**
 * Many packets, one flush: {@link io.github.solarbiscuit.aegis.netty.flush.FlushHandler} holds back the flushes of a connection
 * while a burst of packets is sent, {@link io.github.solarbiscuit.aegis.netty.flush.FlushBatch} does it for many connections.
 */
package io.github.solarbiscuit.aegis.netty.flush;
