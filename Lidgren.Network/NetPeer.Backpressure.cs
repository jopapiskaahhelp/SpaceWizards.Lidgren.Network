using System;
using System.Collections.Generic;
using NetEndPoint = System.Net.IPEndPoint;

namespace Lidgren.Network
{
	public partial class NetPeer
	{
		private const float c_bpMinScale = 0.125f;
		private const float c_bpBackoff = 0.5f;
		private const float c_bpRecoveryPerAck = 0.002f;
		private const double c_bpBackoffInterval = 0.1;

		private struct BackpressurePacket
		{
			public byte[] Data;
			public int Length;
			public NetEndPoint Target;
			public double Expires;
		}

		private readonly Queue<BackpressurePacket> m_bpServiceQueue = new Queue<BackpressurePacket>();
		private readonly Queue<BackpressurePacket> m_bpDataQueue = new Queue<BackpressurePacket>();
		private int m_bpQueuedBytes;
		private long m_bpDroppedPackets;
		private float m_bpScale = 1f;
		private double m_bpLastBackoff;

		/// <summary>
		/// Fraction of the reliable send window currently allowed, between a small minimum and 1.
		/// </summary>
		internal float CongestionScale
		{
			get { return m_configuration.m_sendBackpressure ? m_bpScale : 1f; }
		}

		/// <summary>
		/// Bytes currently waiting in the backpressure send queue.
		/// </summary>
		public int BackpressureQueuedBytes
		{
			get { return m_bpQueuedBytes; }
		}

		/// <summary>
		/// Packets dropped by the backpressure queue because it was full or they waited too long.
		/// </summary>
		public long BackpressureDroppedPackets
		{
			get { return m_bpDroppedPackets; }
		}

		/// <summary>
		/// Current congestion scale applied to reliable send windows.
		/// </summary>
		public float BackpressureScale
		{
			get { return CongestionScale; }
		}

		private static bool IsServicePacket(byte[] data, int numBytes)
		{
			return numBytes > 0 && data[0] >= (byte)NetMessageType.LibraryError;
		}

		private bool SendOrQueuePacket(int numBytes, NetEndPoint target, out bool connectionReset)
		{
			connectionReset = false;
			double now = NetTime.Now;
			bool service = IsServicePacket(m_sendBuffer, numBytes);

			if (m_bpQueuedBytes > 0)
			{
				FlushBackpressureQueue(now);
				if (m_bpQueuedBytes > 0)
				{
					EnqueueBackpressurePacket(m_sendBuffer, numBytes, target, service, now);
					return true;
				}
			}

			bool sent = ActuallySendPacket(m_sendBuffer, numBytes, target, out connectionReset);
			if (sent || connectionReset)
				return sent;

			OnSendCongestion(now);
			EnqueueBackpressurePacket(m_sendBuffer, numBytes, target, service, now);
			return true;
		}

		private void EnqueueBackpressurePacket(byte[] data, int numBytes, NetEndPoint target, bool service, double now)
		{
			int cap = m_configuration.m_sendQueueMaxBytes;
			if (numBytes > cap)
			{
				m_bpDroppedPackets++;
				return;
			}

			while (m_bpQueuedBytes + numBytes > cap)
			{
				Queue<BackpressurePacket> victims;
				if (m_bpDataQueue.Count > 0)
					victims = m_bpDataQueue;
				else if (service && m_bpServiceQueue.Count > 0)
					victims = m_bpServiceQueue;
				else
				{
					m_bpDroppedPackets++;
					return;
				}

				var evicted = victims.Dequeue();
				m_bpQueuedBytes -= evicted.Length;
				m_bpDroppedPackets++;
				Recycle(evicted.Data);
			}

			var storage = GetStorage(numBytes);
			Buffer.BlockCopy(data, 0, storage, 0, numBytes);

			var packet = new BackpressurePacket
			{
				Data = storage,
				Length = numBytes,
				Target = target,
				Expires = now + m_configuration.m_sendQueueMaxAge
			};

			(service ? m_bpServiceQueue : m_bpDataQueue).Enqueue(packet);
			m_bpQueuedBytes += numBytes;
		}

		private void DropExpiredBackpressurePackets(Queue<BackpressurePacket> queue, double now)
		{
			while (queue.Count > 0 && now > queue.Peek().Expires)
			{
				var expired = queue.Dequeue();
				m_bpQueuedBytes -= expired.Length;
				m_bpDroppedPackets++;
				Recycle(expired.Data);
			}
		}

		private bool FlushBackpressureQueue(Queue<BackpressurePacket> queue, double now)
		{
			while (queue.Count > 0)
			{
				var packet = queue.Peek();
				bool sent = ActuallySendPacket(packet.Data, packet.Length, packet.Target, out bool reset);
				if (!sent && !reset)
				{
					OnSendCongestion(now);
					return false;
				}

				queue.Dequeue();
				m_bpQueuedBytes -= packet.Length;
				Recycle(packet.Data);
			}

			return true;
		}

		internal void FlushBackpressureQueue(double now)
		{
			if (m_bpQueuedBytes <= 0)
				return;

			DropExpiredBackpressurePackets(m_bpServiceQueue, now);
			DropExpiredBackpressurePackets(m_bpDataQueue, now);

			if (FlushBackpressureQueue(m_bpServiceQueue, now))
				FlushBackpressureQueue(m_bpDataQueue, now);
		}

		private void OnSendCongestion(double now)
		{
			if (now - m_bpLastBackoff < c_bpBackoffInterval)
				return;

			m_bpLastBackoff = now;
			m_bpScale = Math.Max(c_bpMinScale, m_bpScale * c_bpBackoff);
		}

		internal void OnBackpressureAck()
		{
			if (m_bpScale < 1f)
				m_bpScale = Math.Min(1f, m_bpScale + c_bpRecoveryPerAck);
		}
	}
}
