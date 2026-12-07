#pragma once

#include "DatagramDispatcher.h"
#include "NetAddress.h"
#include "UDPDatagramSocket.h"
#include <CrySystem/TimeValue.h>
#include <CryThreading/CryThread.h>
#include <cstdint>
#include <memory>

class CInternetSimulatorSocket final : public CDatagramDispatcher
{
public:
	static IDatagramSocketPtr Find(const CNetAddress& addr, uint32_t flags);

	explicit CInternetSimulatorSocket(CUDPDatagramSocketPtr pChild);
	~CInternetSimulatorSocket() override;

	uint16_t GetBoundPort() const override;
	CNetAddress GetBoundAddress() const override;
	CryStackStringT<char, 512> GetBoundAddressString() const override;
	ESocketResult Send(const CPacket& packet, const CNetAddress& to) override;

	void OnPacket(CTimeValue asyncRecvTime, IDatagramSocket& socket, const CNetAddress& from, std::unique_ptr<CPacket>&& pPacket) override;
	void OnSocketRecvError(IDatagramSocket& socket, const CNetAddress& from, SDisconnectionInfo&& disconnection) override;

private:
	struct alignas(8) SState
	{
		CIGCriticalSection m_lock;
		bool m_bLossBadState = false;
		uint32_t m_cycleCounter = 0;
		float m_lastDelay = 0.0f;
		uint64_t m_delayedBytes = 0;
		uint64_t m_sendBufferBytes = 0;
		CTimeValue m_lastSendTime;
	};

	bool IsPacketLost(uint32_t burstLength, float lossRate, SState& state);
	static float GetPacketDelay(
		float minLagSeconds,
		float maxLagSeconds,
		int lagMode,
		uint32_t cycleLength,
		uint32_t packetBytes,
		int bandwidthLimit,
		float bandwidthMaxDelay,
		SState& state);

	CUDPDatagramSocketPtr m_pChild;
	SState m_sendState;
	SState m_recvState;
};
