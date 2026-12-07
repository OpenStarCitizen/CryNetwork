#pragma once

#include "Packet.h"
#include <cstdint>

class CNetTimer;

class CPacketTypeMetrics
{
public:
	struct SPacketTypeMetrics
	{
		uint32_t m_count = 0;
		uint32_t m_bytes = 0;
	};

	explicit CPacketTypeMetrics(CNetTimer& netTimer);
	~CPacketTypeMetrics();

	static void RecordSend(EPacketType type, uint32_t bytes);
	static void RecordRecv(EPacketType type, uint32_t bytes);

private:
	static void RecordPacket(SPacketTypeMetrics (&metrics)[NUM_PACKET_TYPES], EPacketType type, uint32_t bytes);
	void SendPacketRanking(const char* pRankingName, SPacketTypeMetrics (&metrics)[NUM_PACKET_TYPES], const unsigned int maxRanks) const;
	void PacketAnalyticsTimerCallback(CTimeValue asyncExpiryTime);

	SPacketTypeMetrics m_packetSendMetrics[NUM_PACKET_TYPES];
	SPacketTypeMetrics m_packetRecvMetrics[NUM_PACKET_TYPES];
	CNetTimer* m_netTimer;

	static CPacketTypeMetrics* s_pThis;
};
