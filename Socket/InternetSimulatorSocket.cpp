#include "StdAfx.h"
#include "InternetSimulatorSocket.h"
#include "../Gateway/Packet.h"
#include "../NetCVars.h"
#include "../Network.h"
#include <algorithm>
#include <cfloat>
#include <cmath>
#include <map>
#include <random>

static CIGCriticalSection g_lock;
static std::mt19937 g_generator;
static std::uniform_real_distribution<float> g_uniform(0.0f, 1.0f);
static std::normal_distribution<float> g_normal(0.0f, 1.0f);
static CIGCriticalSection g_socketsLock;
static std::map<CNetAddress, CInternetSimulatorSocket*> g_sockets;

IDatagramSocketPtr CInternetSimulatorSocket::Find(const CNetAddress& addr, uint32_t flags)
{
	(void)flags;
	CryAutoLock<CIGCriticalSection> lock(g_socketsLock, "class std::shared_ptr<struct IDatagramSocket> __cdecl CInternetSimulatorSocket::Find(const class CNetAddress &,unsigned int)", true);
	const std::map<CNetAddress, CInternetSimulatorSocket*>::const_iterator it = g_sockets.find(addr);
	if (it == g_sockets.end())
	{
		return nullptr;
	}
	return it->second->shared_from_this();
}

CInternetSimulatorSocket::CInternetSimulatorSocket(CUDPDatagramSocketPtr pChild)
	: m_pChild(std::move(pChild))
{
	if (m_pChild != nullptr)
	{
		m_pChild->RegisterListener(this);
		CryAutoLock<CIGCriticalSection> lock(g_socketsLock, "__cdecl CInternetSimulatorSocket::CInternetSimulatorSocket(class std::shared_ptr<class CUDPDatagramSocket>)", true);
		g_sockets[m_pChild->GetBoundAddress()] = this;
	}
}

CInternetSimulatorSocket::~CInternetSimulatorSocket()
{
	if (m_pChild != nullptr)
	{
		m_pChild->UnregisterListener(this);
		CryAutoLock<CIGCriticalSection> lock(g_socketsLock, "__cdecl CInternetSimulatorSocket::~CInternetSimulatorSocket(void)", true);
		g_sockets.erase(m_pChild->GetBoundAddress());
	}
}

uint16_t CInternetSimulatorSocket::GetBoundPort() const
{
	return m_pChild->GetBoundPort();
}

CNetAddress CInternetSimulatorSocket::GetBoundAddress() const
{
	return m_pChild->GetBoundAddress();
}

CryStackStringT<char, 512> CInternetSimulatorSocket::GetBoundAddressString() const
{
	return m_pChild->GetBoundAddressString();
}

bool CInternetSimulatorSocket::IsPacketLost(uint32_t burstLength, float lossRate, SState& state)
{
	if (lossRate <= FLT_EPSILON)
	{
		return false;
	}

	CryAutoLock<CIGCriticalSection> stateLock(state.m_lock, "bool __cdecl CInternetSimulatorSocket::IsPacketLost(unsigned int,float,struct CInternetSimulatorSocket::SState &)", true);
	const float avgBurst = std::max(1.0f, static_cast<float>(burstLength));
	const float probLeaveBad = 1.0f / avgBurst;
	const float probEnterBad = lossRate >= 1.0f ? 1.0f : (probLeaveBad * lossRate / (1.0f - lossRate));
	const float clampedEnterBad = 1.0f - std::exp(-probEnterBad);

	float roll = 0.0f;
	{
		CryAutoLock<CIGCriticalSection> rngLock(g_lock, "bool __cdecl CInternetSimulatorSocket::IsPacketLost(unsigned int,float,struct CInternetSimulatorSocket::SState &)", true);
		roll = g_uniform(g_generator);
	}

	if (state.m_bLossBadState)
	{
		state.m_bLossBadState = roll >= probLeaveBad;
		return true;
	}

	if (roll < clampedEnterBad)
	{
		state.m_bLossBadState = true;
		return true;
	}

	return false;
}

float CInternetSimulatorSocket::GetPacketDelay(
	float minLagSeconds,
	float maxLagSeconds,
	int lagMode,
	uint32_t cycleLength,
	uint32_t packetBytes,
	int bandwidthLimit,
	float bandwidthMaxDelay,
	SState& state)
{
	const float lagSpan = maxLagSeconds - minLagSeconds;
	CryAutoLock<CIGCriticalSection> stateLock(state.m_lock, "float __cdecl CInternetSimulatorSocket::GetPacketDelay(float,float,int,unsigned int,unsigned int,int,float,struct CInternetSimulatorSocket::SState &)", true);

	uint32_t cycle = state.m_cycleCounter;
	const uint32_t effectiveCycleLength = std::max<uint32_t>(1u, cycleLength);
	if (cycle >= effectiveCycleLength)
	{
		cycle = 0;
		state.m_cycleCounter = 0;
	}

	float delay = state.m_lastDelay;
	switch (lagMode)
	{
	case 1:
		delay = (2u * cycle < effectiveCycleLength) ? minLagSeconds : maxLagSeconds;
		break;
	case 2:
		delay = maxLagSeconds;
		if (effectiveCycleLength > 1u)
		{
			delay = maxLagSeconds - (static_cast<float>(cycle) * lagSpan / static_cast<float>(effectiveCycleLength));
		}
		break;
	case 3:
		delay = minLagSeconds;
		if (effectiveCycleLength > 1u)
		{
			delay = minLagSeconds + (static_cast<float>(cycle) * lagSpan / static_cast<float>(effectiveCycleLength));
		}
		break;
	case 4:
	{
		const float phase = static_cast<float>(cycle) * 6.2831855f / static_cast<float>(effectiveCycleLength);
		delay = minLagSeconds + ((1.0f - std::cos(phase)) * (lagSpan * 0.5f));
		break;
	}
	case 5:
		if (cycle == 0u)
		{
			CryAutoLock<CIGCriticalSection> rngLock(g_lock, "float __cdecl CInternetSimulatorSocket::GetPacketDelay(float,float,int,unsigned int,unsigned int,int,float,struct CInternetSimulatorSocket::SState &)", true);
			delay = minLagSeconds + g_uniform(g_generator) * lagSpan;
		}
		break;
	case 6:
		if (cycle == 0u)
		{
			const float mean = (minLagSeconds + maxLagSeconds) * 0.5f;
			const float sigma = (maxLagSeconds - mean) / 3.0f;
			CryAutoLock<CIGCriticalSection> rngLock(g_lock, "float __cdecl CInternetSimulatorSocket::GetPacketDelay(float,float,int,unsigned int,unsigned int,int,float,struct CInternetSimulatorSocket::SState &)", true);
			const float candidate = mean + g_normal(g_generator) * sigma;
			if (candidate >= minLagSeconds && candidate <= maxLagSeconds)
			{
				delay = candidate;
			}
			else
			{
				delay = minLagSeconds + g_uniform(g_generator) * lagSpan;
			}
		}
		break;
	case 7:
		if (cycle == 0u)
		{
			const float logMin = std::log(std::max(minLagSeconds, FLT_EPSILON));
			const float logMax = std::log(std::max(maxLagSeconds, FLT_EPSILON));
			const float logMean = (logMin + logMax) * 0.5f;
			const float logSigma = (logMax - logMean) / 3.0f;
			CryAutoLock<CIGCriticalSection> rngLock(g_lock, "float __cdecl CInternetSimulatorSocket::GetPacketDelay(float,float,int,unsigned int,unsigned int,int,float,struct CInternetSimulatorSocket::SState &)", true);
			const float candidate = std::exp(logMean + g_normal(g_generator) * logSigma);
			if (candidate >= minLagSeconds && candidate <= maxLagSeconds)
			{
				delay = candidate;
			}
			else
			{
				delay = minLagSeconds + g_uniform(g_generator) * lagSpan;
			}
		}
		break;
	default:
		delay = maxLagSeconds;
		break;
	}

	++state.m_cycleCounter;
	state.m_lastDelay = delay;

	if (delay > 2.3841858e-7f)
	{
		if (bandwidthLimit > 0)
		{
			const int64_t excessBits = 8LL * static_cast<int64_t>(packetBytes + state.m_delayedBytes)
				- static_cast<int64_t>(static_cast<float>(bandwidthLimit) * minLagSeconds);
			if (excessBits > 0)
			{
				const float extraDelay = static_cast<float>(excessBits) / static_cast<float>(bandwidthLimit);
				if (extraDelay > bandwidthMaxDelay)
				{
					return FLT_MAX;
				}
				delay += extraDelay;
			}
		}
		state.m_delayedBytes += packetBytes;
	}
	else
	{
		delay = 0.0f;
	}

	return delay;
}

ESocketResult CInternetSimulatorSocket::Send(const CPacket& packet, const CNetAddress& to)
{
	if (to.IsLocal())
	{
		return m_pChild->Send(packet, to);
	}

	const uint32_t packetBytes = packet.GetSendInfo().m_numBytes + 94u;
	const CNetCVars& cvars = CNetCVars::Get();
	const int wouldBlockBandwidth = cvars.net_sim_send_wouldblock_bandwidth;
	const int wouldBlockBytes = cvars.net_sim_send_wouldblock_bytes;

	if (wouldBlockBandwidth > 0 && wouldBlockBytes > 0)
	{
		CryAutoLock<CIGCriticalSection> stateLock(m_sendState.m_lock, "enum ESocketResult __cdecl CInternetSimulatorSocket::Send(const class CPacket &,const class CNetAddress &)", true);
		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		const double elapsedSeconds = (now - m_sendState.m_lastSendTime).GetSecondsAsDouble();
		const uint64_t drained = static_cast<uint64_t>(static_cast<float>(elapsedSeconds) * static_cast<float>(wouldBlockBandwidth) * 0.125f);
		if (drained != 0)
		{
			m_sendState.m_lastSendTime = now;
			m_sendState.m_sendBufferBytes = m_sendState.m_sendBufferBytes > drained ? (m_sendState.m_sendBufferBytes - drained) : 0;
		}

		if (m_sendState.m_sendBufferBytes + packetBytes > static_cast<uint64_t>(wouldBlockBytes))
		{
			return ESocketResult::WouldBlock;
		}

		m_sendState.m_sendBufferBytes += packetBytes;
	}

	if (IsPacketLost(static_cast<uint32_t>(cvars.net_sim_send_loss_burst), cvars.net_sim_send_loss_rate / 100.0f, m_sendState))
	{
		return ESocketResult::Success;
	}

	const float delaySeconds = GetPacketDelay(
		cvars.net_sim_send_lag_min / 1000.0f,
		cvars.net_sim_send_lag_max / 1000.0f,
		cvars.net_sim_send_lag_mode,
		static_cast<uint32_t>(cvars.net_sim_send_lag_cycle),
		packetBytes,
		cvars.net_sim_send_bandwidth_limit,
		cvars.net_sim_send_bandwidth_max_delay,
		m_sendState);

	if (delaySeconds <= FLT_EPSILON)
	{
		return m_pChild->Send(packet, to);
	}

	if (delaySeconds >= FLT_MAX)
	{
		return ESocketResult::Success;
	}

	const CTimeValue sendTime = gEnv->pTimer->GetAsyncTime() + CTimeValue(static_cast<double>(delaySeconds));
	std::shared_ptr<CPacket> pPacketCopy(new CPacket(packet));
	std::weak_ptr<IDatagramSocket> pWeakThis = weak_from_this();

	CNetwork::Get()->GetTimer().AddTimer(
		sendTime,
		[pWeakThis, pPacketCopy, packetBytes, to](CTimeValue)
		{
			const IDatagramSocketPtr pLocked = pWeakThis.lock();
			if (pLocked != nullptr)
			{
				CInternetSimulatorSocket* pThis = static_cast<CInternetSimulatorSocket*>(pLocked.get());
				{
					CryAutoLock<CIGCriticalSection> stateLock(pThis->m_sendState.m_lock, "void __cdecl CInternetSimulatorSocket::Send::<lambda_1>::operator ()(class CTimeValue) const", true);
					CRY_ASSERT(pThis->m_sendState.m_delayedBytes >= packetBytes);
					pThis->m_sendState.m_delayedBytes -= packetBytes;
				}
				pThis->m_pChild->Send(*pPacketCopy, to);
			}
		});

	return ESocketResult::Success;
}

void CInternetSimulatorSocket::OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket)
{
	(void)socket;
	if (pPacket == nullptr)
	{
		return;
	}

	if (from.IsLocal())
	{
		CDatagramDispatcher::OnPacket(asyncRecvTime, *this, from, std::move(pPacket));
		return;
	}

	const CNetCVars& cvars = CNetCVars::Get();
	if (IsPacketLost(static_cast<uint32_t>(cvars.net_sim_recv_loss_burst), cvars.net_sim_recv_loss_rate / 100.0f, m_recvState))
	{
		return;
	}

	const uint32_t packetBytes = static_cast<uint32_t>(pPacket->GetReceivedBytes() + 94);
	const float delaySeconds = GetPacketDelay(
		cvars.net_sim_recv_lag_min / 1000.0f,
		cvars.net_sim_recv_lag_max / 1000.0f,
		cvars.net_sim_recv_lag_mode,
		static_cast<uint32_t>(cvars.net_sim_recv_lag_cycle),
		packetBytes,
		cvars.net_sim_recv_bandwidth_limit,
		cvars.net_sim_recv_bandwidth_max_delay,
		m_recvState);

	if (delaySeconds <= FLT_EPSILON)
	{
		CDatagramDispatcher::OnPacket(asyncRecvTime, *this, from, std::move(pPacket));
		return;
	}

	if (delaySeconds >= FLT_MAX)
	{
		return;
	}

	const CTimeValue deliverTime = asyncRecvTime + CTimeValue(static_cast<double>(delaySeconds));
	std::shared_ptr<CPacket> pSharedPacket(std::move(pPacket));
	std::weak_ptr<IDatagramSocket> pWeakThis = weak_from_this();

	CNetwork::Get()->GetTimer().AddTimer(
		deliverTime,
		[pWeakThis, from, pSharedPacket, packetBytes](CTimeValue)
		{
			const IDatagramSocketPtr pLocked = pWeakThis.lock();
			if (pLocked != nullptr)
			{
				CInternetSimulatorSocket* pThis = static_cast<CInternetSimulatorSocket*>(pLocked.get());
				{
					CryAutoLock<CIGCriticalSection> stateLock(pThis->m_recvState.m_lock, "void __cdecl CInternetSimulatorSocket::OnPacket::<lambda_1>::operator ()(class CTimeValue) const", true);
					CRY_ASSERT(pThis->m_recvState.m_delayedBytes >= packetBytes);
					pThis->m_recvState.m_delayedBytes -= packetBytes;
				}
				std::unique_ptr<CPacket> pDelivered = std::make_unique<CPacket>(*pSharedPacket);
				const CTimeValue deliverAsyncTime = gEnv->pTimer->GetAsyncTime();
				pThis->CDatagramDispatcher::OnPacket(deliverAsyncTime, *pThis, from, std::move(pDelivered));
			}
		});
}

void CInternetSimulatorSocket::OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection)
{
	(void)socket;
	CDatagramDispatcher::OnSocketRecvError(*this, from, std::move(disconnection));
}
