#include "StdAfx.h"
#include "PacketTypeMetrics.h"
#include <algorithm>

CPacketTypeMetrics* CPacketTypeMetrics::s_pThis = nullptr;

CPacketTypeMetrics::CPacketTypeMetrics(CNetTimer& netTimer)
	: m_netTimer(&netTimer)
{
	CRY_ASSERT(s_pThis == nullptr);
	s_pThis = this;
	PacketAnalyticsTimerCallback(CTimeValue());
}

CPacketTypeMetrics::~CPacketTypeMetrics()
{
	if (s_pThis == this)
	{
		s_pThis = nullptr;
	}
}

void CPacketTypeMetrics::RecordPacket(SPacketTypeMetrics (&metrics)[NUM_PACKET_TYPES], EPacketType type, uint32_t bytes)
{
	if (!gEnv->bServer || !gEnv->bClient)
	{
		if (static_cast<uint8_t>(type) < static_cast<uint8_t>(NUM_PACKET_TYPES))
		{
			const int64_t delta = (static_cast<int64_t>(bytes + 94) << 32) | 1LL;
			_InterlockedAdd64(reinterpret_cast<volatile int64_t*>(&metrics[type]), delta);
		}
		else
		{
			CRY_ASSERT(false, "Invalid packet type");
		}
	}
}

void CPacketTypeMetrics::RecordSend(EPacketType type, uint32_t bytes)
{
	if (s_pThis != nullptr)
	{
		RecordPacket(s_pThis->m_packetSendMetrics, type, bytes);
	}
}

void CPacketTypeMetrics::RecordRecv(EPacketType type, uint32_t bytes)
{
	if (s_pThis != nullptr)
	{
		RecordPacket(s_pThis->m_packetRecvMetrics, type, bytes);
	}
}

void CPacketTypeMetrics::SendPacketRanking(const char* pRankingName, SPacketTypeMetrics (&metrics)[NUM_PACKET_TYPES], const unsigned int maxRanks) const
{
	struct SPacketTypeReport
	{
		SPacketTypeMetrics m_metrics;
		unsigned int m_type = 0;
	};

	SPacketTypeReport reports[NUM_PACKET_TYPES];
	for (unsigned int i = 0; i < NUM_PACKET_TYPES; ++i)
	{
		const int64_t raw = _InterlockedExchange64(reinterpret_cast<volatile int64_t*>(&metrics[i]), 0);
		std::memcpy(&reports[i].m_metrics, &raw, sizeof(SPacketTypeMetrics));
		reports[i].m_type = i;
	}

	if (!gEnv->bServer || !gEnv->bClient)
	{
		std::partial_sort(
			reports,
			reports + maxRanks,
			reports + NUM_PACKET_TYPES,
			[](const SPacketTypeReport& lhs, const SPacketTypeReport& rhs)
			{
				return lhs.m_metrics.m_bytes > rhs.m_metrics.m_bytes;
			});

		static const char* const s_packetTypeNames[NUM_PACKET_TYPES] =
		{
			"ConnectRequest",
			"ConnectAck",
			"KeepAlive",
			"Ping",
			"Pong",
			"Disconnect",
			"DisconnectAck",
			"ReplicationData",
			"ReplicationAck",
			"AntiCheatServer",
			"AntiCheatClient"
		};

		for (unsigned int i = 0; i < maxRanks; ++i)
		{
			if (reports[i].m_metrics.m_bytes == 0)
			{
				break;
			}

			Analytics::SAnalyticsData data;
			data.AddKeyValue("packetType", s_packetTypeNames[reports[i].m_type]);
			data.AddKeyValue("count", reports[i].m_metrics.m_count);
			data.AddKeyValue("bits", 8 * reports[i].m_metrics.m_bytes);
			gEnv->pAnalytics->Event(
				"void __cdecl CPacketTypeMetrics::SendPacketRanking(const char *,struct CPacketTypeMetrics::SPacketTypeMetrics (&)[11],const unsigned int) const",
				pRankingName,
				data);
		}
	}
}

void CPacketTypeMetrics::PacketAnalyticsTimerCallback(CTimeValue asyncExpiryTime)
{
	const float periodSeconds = CNetCVars::Get().net_packet_analytics_update_interval;
	if (periodSeconds > 0.0f)
	{
		const int maxRanksConfig = CNetCVars::Get().net_packet_analytics_max_ranks;
		if (maxRanksConfig > 0)
		{
			const unsigned int maxRanks = std::min(static_cast<unsigned int>(maxRanksConfig), static_cast<unsigned int>(NUM_PACKET_TYPES));
			SendPacketRanking("Packet.Write", m_packetSendMetrics, maxRanks);
			SendPacketRanking("Packet.Read", m_packetRecvMetrics, maxRanks);

			const CTimeValue interval(static_cast<double>(CNetCVars::Get().net_packet_analytics_update_interval));
			const CTimeValue nextExpiry = gEnv->pTimer->GetAsyncTime() + interval;
			m_netTimer->AddTimer(
				nextExpiry,
				[](CTimeValue expiry)
				{
					s_pThis->PacketAnalyticsTimerCallback(expiry);
				});
		}
	}
}
