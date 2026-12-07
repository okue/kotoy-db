package kotoy.partition

import org.apache.ratis.conf.Parameters
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.proto.RaftProtos.*
import org.apache.ratis.thirdparty.io.grpc.*

/** Cuts peer-to-peer traffic across a one-versus-two partition; client RPCs still work. */
internal class PeerPartition {
    @Volatile var isolated: String? = null

    val loseClientReply = java.util.concurrent.atomic.AtomicBoolean(false)
    @Volatile var interruptInstallAt: String? = null
    val interrupted = java.util.concurrent.CountDownLatch(1)

    fun parameters(receiver: String) = Parameters().also { params ->
        GrpcConfigKeys.Server.setServicesCustomizer(params) { builder, _ ->
            builder.intercept(object : ServerInterceptor {
                override fun <Q, R> interceptCall(call: ServerCall<Q, R>, headers: Metadata,
                    next: ServerCallHandler<Q, R>): ServerCall.Listener<Q> {
                    val outbound = object : ForwardingServerCall.SimpleForwardingServerCall<Q, R>(call) {
                        var lost = false
                        override fun sendMessage(reply: R) {
                            if (reply is RaftClientReplyProto && loseClientReply.compareAndSet(true, false)) lost = true
                            else super.sendMessage(reply)
                        }
                        override fun close(status: Status, trailers: Metadata) {
                            super.close(if (lost) Status.UNAVAILABLE.withDescription("lost committed reply") else status, trailers)
                        }
                    }
                    val listener = next.startCall(outbound, headers)
                    return object : ForwardingServerCallListener.SimpleForwardingServerCallListener<Q>(listener) {
                        private var rejected = false
                        override fun onMessage(message: Q) {
                            val rpc = when (message) {
                                is AppendEntriesRequestProto -> message.serverRequest
                                is RequestVoteRequestProto -> message.serverRequest
                                is InstallSnapshotRequestProto -> message.serverRequest
                                is StartLeaderElectionRequestProto -> message.serverRequest
                                else -> null
                            }
                            val cut = isolated
                            val split = cut != null && rpc != null &&
                                ((receiver == cut) != (rpc.requestorId.toStringUtf8() == cut))
                            val interrupt = receiver == interruptInstallAt && message is InstallSnapshotRequestProto &&
                                message.snapshotChunk.done
                            if (!rejected && (split || interrupt)) {
                                if (interrupt) interrupted.countDown()
                                rejected = true
                                call.close(Status.UNAVAILABLE.withDescription("test partition"), Metadata())
                            }
                            if (!rejected) super.onMessage(message)
                        }

                        override fun onHalfClose() {
                            if (!rejected) super.onHalfClose()
                        }
                    }
                }
            })
        }
    }
}
