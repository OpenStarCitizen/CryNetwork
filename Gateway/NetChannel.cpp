#include "StdAfx.h"
#include <CryNetwork/IShardSupervisorService.h>
#include "NetChannel.h"
#include "AntiCheat.h"
#include "HalfSipHash.h"
#include "NetNub.h"
#include "PacketTypeMetrics.h"
#include "../NetCVars.h"
#include "../Network.h"
#include "../Replication/ReplicationView.h"
#include "../Replication/ReplicationViewNetworked.h"
#include <algorithm>
#include <cctype>
#include <cstdlib>
#include <cstring>
#include <utility>

static const char* GetMapName()
{
	const char* mapName = nullptr;
	if (gEnv->bDedicated)
	{
		if (ICIGServicesInternal* pServices = gEnv->pCIGServices->GetInternal())
		{
			if (IShardSupervisorService* pShard = pServices->GetShardSupervisorService())
			{
				mapName = pShard->GetMapName();
				if (mapName != nullptr)
				{
					return mapName;
				}
			}
		}
	}

	if (IConsole* pConsole = gEnv->pConsole)
	{
		if (ICVar* pCVar = pConsole->GetCVar("sv_map"))
		{
			mapName = pCVar->GetString();
		}
	}

	return mapName != nullptr ? mapName : "<no map>";
}

static const char* GetGameRules()
{
	const char* gameRules = nullptr;
	if (gEnv->bDedicated)
	{
		if (ICIGServicesInternal* pServices = gEnv->pCIGServices->GetInternal())
		{
			if (IShardSupervisorService* pShard = pServices->GetShardSupervisorService())
			{
				gameRules = pShard->GetGameMode();
				if (gameRules != nullptr)
				{
					return gameRules;
				}
			}
		}
	}

	if (IConsole* pConsole = gEnv->pConsole)
	{
		if (ICVar* pCVar = pConsole->GetCVar("sv_gamerules"))
		{
			gameRules = pCVar->GetString();
		}
	}

	return gameRules != nullptr ? gameRules : "<no gamerules>";
}

CNetChannel::CNetChannel(
	const CNetAddress& ipRemote,
	SConnectionParams params,
	EHostType remoteHostType,
	CNetNub* pNub,
	std::shared_ptr<IDatagramSocket> pSocket)
	: m_remoteIp(ipRemote)
	, m_params(std::move(params))
	, m_remoteHostType(remoteHostType)
	, m_isLocal(ipRemote.IsLocal())
	, m_initTime(gEnv->pTimer->GetAsyncTime())
	, m_connectionId(CConnectionIdManager::Get().Allocate())
	, m_channelName(m_remoteIp.ToString())
	, m_pNub(pNub)
	, m_pSocket(std::move(pSocket))
	, m_status(EChannelStatus::Connecting)
	, m_lastSendTime(m_initTime)
	, m_lastRecvTime(m_initTime)
{
	m_lastAdmissionToken.m_keyIndex = 0xDC;
	m_lastAdmissionToken.m_token = htonl(0xC5E73E61u);

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
		"Channel Created",
		"map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$",
		cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
		cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
		static_cast<uint32_t>(m_connectionId.m_index),
		static_cast<uint32_t>(m_connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
		static_cast<float>(uptime.GetSecondsAsDouble()));

	if (gEnv->bDedicated)
	{
		if (ICIGServicesInternal* pServices = gEnv->pCIGServices->GetInternal())
		{
			if (IShardSupervisorService* pShard = pServices->GetShardSupervisorService())
			{
				pShard->OnConnectedToShard(
					m_params.m_info.m_sessionGuid,
					m_channelName,
					m_params.m_info.m_serviceId,
					m_params.m_info.m_unitClaimLabel);
			}
		}
	}

	m_pReplicationView = CReplicationViewNetworked::CreateReplicationViewNetworked(this, remoteHostType);
	m_encryptionKeyExchange.GenerateKeyPair();
	m_decryptionKeyExchange.GenerateKeyPair();
	m_initializationVectorExchange.GenerateKeyPair();
}

CNetChannel::~CNetChannel()
{
	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
		"Channel Destroyed",
		"map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$",
		cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
		cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
		static_cast<uint32_t>(m_connectionId.m_index),
		static_cast<uint32_t>(m_connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
		static_cast<float>(uptime.GetSecondsAsDouble()));

	m_status.store(EChannelStatus::Disconnected);
	UpdateStatsTimerCallback(CTimeValue(int64_t(0)));
	if (m_pReplicationView != nullptr)
	{
		m_pReplicationView->OnChannelDestroyed(eDC_SessionDeleted);
	}
	m_connectionId.RemoveRef();
}

CryStringT<char> CNetChannel::GetRemoteAddressString() const
{
	return m_channelName;
}

void CNetChannel::GetChannelStatistics(CTimeValue asyncTime, SNetChannelStats& stats) const
{
	stats.m_name = m_channelName;

	const SPacketRateStats sentStats = m_sentPacketCalculator.GetStatistics(asyncTime);
	stats.m_bitsPerSecondSent = sentStats.m_bytesPerSecond * 8.0f;
	stats.m_packetLossRate = sentStats.m_lossRate * 100.0f;
	stats.m_packetSendRate = sentStats.m_packetsPerSecond;

	const SPacketRateStats recvStats = m_recvPacketCalculator.GetStatistics(asyncTime);
	stats.m_bitsPerSecondRecv = recvStats.m_bytesPerSecond * 8.0f;
	stats.m_packetRecvRate = recvStats.m_packetsPerSecond;

	stats.m_ping = m_ping.GetLast() * 1000.0f;
	stats.m_pingSmoothed = m_ping.GetAverage() * 1000.0f;
}

const char* CNetChannel::GetNickname() const
{
	return m_params.m_info.m_nickname.c_str();
}

int CNetChannel::GetAccountID() const
{
	return m_params.m_info.m_accountId;
}

EntityId CNetChannel::GetPlayerGEID() const
{
	return m_params.m_info.m_playerGEID;
}

EContextViewState CNetChannel::GetContextViewState() const
{
	if (m_pReplicationView != nullptr)
	{
		return m_pReplicationView->GetLocalState();
	}
	return static_cast<EContextViewState>(0);
}

void CNetChannel::WriteAdmissionToken(CPacket& packet) const
{
	if (m_remoteHostType == EHostType::Replicant)
	{
		packet.SetAdmissionToken(m_lastAdmissionToken);
	}
	else
	{
		const uint64_t key = m_pNub->m_admissionKeyRing.m_keys[m_pNub->m_admissionKeyIndex];
		const uint8_t instanceId = m_pNub->m_instanceId;
		const uint64_t port = htons(m_pSocket->GetBoundPort());
		const uint64_t addrXor = AdmissionAddrXor(m_remoteIp);
		const TAdmissionToken token = HalfSipHash24(key, ((port ^ (static_cast<uint64_t>(instanceId) << 16)) << 32) ^ addrXor);

		SAdmissionTokenCache cache;
		cache.m_keyIndex = instanceId;
		cache.m_token = htonl(token);
		packet.SetAdmissionToken(cache);
	}
}

ESocketResult CNetChannel::SendToSocket(CPacket& packet)
{
	CRY_ASSERT(!packet.GetStream().GetOverflowed());
	CPacket::SSendBufferInfo sendInfo = packet.PrepareToSend();
	if (sendInfo.m_pBuffer == nullptr)
	{
		return static_cast<ESocketResult>(0);
	}

	if (!packet.IsEncrypted() && !packet.HasChecksum())
	{
		if (!packet.AppendChecksum())
		{
			return ESocketResult::WouldBlock;
		}
	}

	CRY_ASSERT(packet.IsEncrypted() || packet.HasChecksum());
	const ESocketResult result = m_pSocket->Send(packet, m_remoteIp);
	if (result == static_cast<ESocketResult>(0))
	{
		m_lastSendTime = gEnv->pTimer->GetAsyncTime();
		if (!gEnv->bServer || !gEnv->bClient)
		{
			CPacketTypeMetrics::RecordSend(packet.GetFrameType(), static_cast<uint32_t>(sendInfo.m_numBytes));
		}
		m_sentPacketCalculator.AddEntry(m_lastSendTime, 1, sendInfo.m_numBytes, 0);
	}

	return result;
}

ESocketResult CNetChannel::Send(CPacket& packet)
{
	WriteAdmissionToken(packet);
	return SendToSocket(packet);
}

ESocketResult CNetChannel::SendEmptyPacketOfType(EPacketType type)
{
	CPacket packet(type);
	WriteAdmissionToken(packet);
	return SendToSocket(packet);
}

ESocketResult CNetChannel::SendEncrypted(CPacket& packet)
{
	WriteAdmissionToken(packet);
	if (!m_isLocal)
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelLock, "enum ESocketResult __cdecl CNetChannel::SendEncrypted(class CPacket &)");
		if (!packet.Encrypt(m_arrEncInitVector, m_pEncrypter.get()))
		{
			return ESocketResult::WouldBlock;
		}
	}
	return SendToSocket(packet);
}

ESocketResult CNetChannel::SendCompressedAndEncrypted(CPacket& packet)
{
	WriteAdmissionToken(packet);
	if (!m_isLocal)
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelLock, "enum ESocketResult __cdecl CNetChannel::SendCompressedAndEncrypted(class CPacket &)");
		if (!packet.CompressAndEncrypt(m_compressionStats, m_arrEncInitVector, m_pEncrypter.get()))
		{
			return ESocketResult::WouldBlock;
		}
	}
	return SendToSocket(packet);
}

void CNetChannel::QueueTimerCallback(ETimerCallbackFlag flag, CTimeValue expiryTime, TTimerCallback pCallback)
{
	const uint16_t bit = static_cast<uint16_t>(flag);
	uint16_t prevFlags = m_timerCallbackFlags;
	while (true)
	{
		const uint16_t observed = _InterlockedCompareExchange16(
			reinterpret_cast<volatile short*>(&m_timerCallbackFlags),
			static_cast<short>(prevFlags | bit),
			static_cast<short>(prevFlags));
		if (observed == prevFlags)
		{
			break;
		}
		prevFlags = observed;
	}

	if ((prevFlags & bit) != 0)
	{
		return;
	}

	std::weak_ptr<CNetChannel> pWeakThis = weak_from_this();
	if (pWeakThis.expired())
	{
		CIG_TRACE_CRITICAL(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"Queue Channel Timer Failed",
			"Cannot queue a timer callback until the CNetChannel object is constructed and owned! Did you try to add a timer in the constructor?");
		return;
	}

	CNetwork::Get()->GetTimer().AddTimer(
		expiryTime,
		[bit, pWeakThis, pCallback](CTimeValue asyncExpiryTime)
		{
			if (const std::shared_ptr<CNetChannel> pThis = pWeakThis.lock())
			{
				if (pThis->m_status.load() != EChannelStatus::Disconnected)
				{
					uint16_t curFlags = pThis->m_timerCallbackFlags;
					uint16_t prevBits = 0;
					while (true)
					{
						prevBits = curFlags;
						curFlags = _InterlockedCompareExchange16(
							reinterpret_cast<volatile short*>(&pThis->m_timerCallbackFlags),
							static_cast<short>(prevBits & ~bit),
							static_cast<short>(prevBits));
						if (curFlags == prevBits)
						{
							break;
						}
					}
					CRY_ASSERT((prevBits & bit) != 0);
					(pThis.get()->*pCallback)(asyncExpiryTime);
				}
			}
		});
}

void CNetChannel::UpdateStatsTimerCallback(CTimeValue asyncExpiryTime)
{
	if (m_isLocal || m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	{
		CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::UpdateStatsTimerCallback(class CTimeValue)");
		const SPacketRateStats recvStats = m_recvPacketCalculator.GetStatistics(asyncTime);
		m_statistics.m_bitsPerSecondDown = recvStats.m_bytesPerSecond * 8.0f;

		const SPacketRateStats sentStats = m_sentPacketCalculator.GetStatistics(asyncTime);
		m_statistics.m_bitsPerSecondUp = sentStats.m_bytesPerSecond * 8.0f;
	}

	SNetChannelStats stats;
	GetChannelStatistics(asyncTime, stats);

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol, ETraceTag::Analytics },
		"Channel Stats",
		"map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$ msMsgPing[$$] percentMsgLoss[$$] bpsBwDn[$$] bpsBwUp[$$] pcktRateSend[$$] pcktRateRecv[$$]",
		cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
		cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
		static_cast<uint32_t>(m_connectionId.m_index),
		static_cast<uint32_t>(m_connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
		static_cast<float>(uptime.GetSecondsAsDouble()),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_ping, "msMsgPing"),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_packetLossRate, "percentMsgLoss"),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_bitsPerSecondRecv, "bpsBwDn"),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_bitsPerSecondSent, "bpsBwUp"),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_packetSendRate, "pcktRateSend"),
		cig_trace::details::SField_float<cigTraceFldDef_Float>(stats.m_packetRecvRate, "pcktRateRecv"));

	Analytics::SAnalyticsData analytics;
	analytics.AddKeyValue("channel", stats.m_name.c_str());
	analytics.AddKeyValue("msMsgPing", stats.m_ping);
	analytics.AddKeyValue("pcktRateDn", stats.m_packetRecvRate);
	analytics.AddKeyValue("pcktRateUp", stats.m_packetSendRate);
	analytics.AddKeyValue("pcktLossPercent", stats.m_packetLossRate);
	analytics.AddKeyValue("bpsBwDn", stats.m_bitsPerSecondRecv);
	analytics.AddKeyValue("bpsBwUp", stats.m_bitsPerSecondSent);
	gEnv->pAnalytics->Event("void __cdecl CNetChannel::UpdateStatsTimerCallback(class CTimeValue)", "NetHeartbeat", analytics);

	const int heartbeatRate = gEnv->bClient
		? CNetCVars::Get().net_heartbeat_clientSendRateSec
		: CNetCVars::Get().net_heartbeat_serverSendRateSec;

	QueueTimerCallback(
		ETimerCallbackFlag::UpdateStats,
		asyncTime + CTimeValue::FromSeconds(static_cast<float>(heartbeatRate)),
		&CNetChannel::UpdateStatsTimerCallback);
}

void CNetChannel::PingTimerCallback(CTimeValue asyncExpiryTime)
{
	if (m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	SendPing();
	const float interval = (m_pReplicationView != nullptr && m_pReplicationView->GetLocalState() > eCVS_ReadyToStream)
		? CNetCVars::Get().net_chan_ping_timeout
		: CNetCVars::Get().net_chan_ping_timeout_initial;

	QueueTimerCallback(
		ETimerCallbackFlag::Ping,
		gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(interval),
		&CNetChannel::PingTimerCallback);
}

float CNetChannel::GetPing(bool smoothed) const
{
	return smoothed ? m_ping.GetAverage() : m_ping.GetLast();
}

void CNetChannel::SetRemoteNetworkNodeId(SNetworkNodeId nodeId)
{
	CRY_ASSERT(m_params.m_info.m_remoteNodeId == INVALID_NETWORK_NODE_ID);
	m_params.m_info.m_remoteNodeId = nodeId;
}

void CNetChannel::ProcessPacket(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPacket)
{
	CPacket* const pRawPacket = pPacket.get();
	if (pRawPacket == nullptr)
	{
		return;
	}

	const EPacketType frameType = pRawPacket->GetFrameType();
	CRY_ASSERT(pRawPacket->GetReceivedBytes() > 0);
	m_recvPacketCalculator.AddEntry(asyncRecvTime, 1, static_cast<size_t>(pRawPacket->GetReceivedBytes()), 0);
	if (!gEnv->bServer || !gEnv->bClient)
	{
		CPacketTypeMetrics::RecordRecv(frameType, static_cast<uint32_t>(pRawPacket->GetReceivedBytes()));
	}

	CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::ProcessPacket(class CTimeValue,class std::unique_ptr<class CPacket,struct std::default_delete<class CPacket> > &&)");
	m_lastRecvTime = asyncRecvTime;
	m_lastAdmissionToken = pRawPacket->GetAdmissionToken();

	const EChannelStatus curStatus = m_status.load();
	if (curStatus >= EChannelStatus::Disconnecting)
	{
		switch (frameType)
		{
		case EPacketType::ConnectRequest:
			OnDisconnectionCompleted();
			break;
		case EPacketType::Disconnect:
		case EPacketType::DisconnectAck:
			SendEmptyPacketOfType(EPacketType::DisconnectAck);
			OnDisconnectionCompleted();
			break;
		default:
			SendDisconnect();
			break;
		}
		return;
	}

	if (curStatus == EChannelStatus::Connecting)
	{
		switch (frameType)
		{
		case EPacketType::ConnectRequest:
			if (pRawPacket->GetStream().GetBitPos() == 0)
			{
				CryStringT<char> sessionGuid;
				SNetworkNodeId nodeId = INVALID_NETWORK_NODE_ID;
				CryStringT<char> serviceId;
				if (!ProcessConnectRequestHeader(m_pNub, this, m_remoteIp, *pRawPacket, sessionGuid, nodeId, serviceId)
					|| sessionGuid.compare(m_params.m_info.m_sessionGuid) != 0)
				{
					return;
				}
			}
			ProcessConnectRequestBody(std::move(pPacket));
			break;
		case EPacketType::ConnectAck:
			ProcessConnectAck(std::move(pPacket));
			break;
		case EPacketType::Disconnect:
			ProcessDisconnect(std::move(pPacket));
			break;
		default:
			break;
		}
		return;
	}

	CRY_ASSERT(curStatus == EChannelStatus::Connected);
	if (!pRawPacket->DecryptAndDecompress(m_arrDecInitVector, m_pDecrypter.get(), m_decompressionStats))
	{
		return;
	}

	switch (frameType)
	{
	case EPacketType::Ping:
		ProcessPing(asyncRecvTime, std::move(pPacket));
		break;
	case EPacketType::Pong:
		ProcessPong(asyncRecvTime, std::move(pPacket));
		break;
	case EPacketType::Disconnect:
		ProcessDisconnect(std::move(pPacket));
		break;
	case EPacketType::ReplicationData:
	case EPacketType::ReplicationAck:
		if (m_pReplicationView != nullptr)
		{
			CigOptionalErrorResult<SDisconnectionInfo> result = m_pReplicationView->OnPacket(asyncRecvTime, std::move(pPacket));
			if (!result)
			{
				Disconnect(std::move(result.GetError()));
			}
		}
		break;
	case EPacketType::AntiCheatServer:
		ProcessAntiCheatServer(pRawPacket->GetStream());
		break;
	case EPacketType::AntiCheatClient:
		CRY_ASSERT_MESSAGE(!IsLocal(), "Should not be called in single player");
		if (CAntiCheatServer* pAntiCheatServer = CNetwork::Get()->GetAntiCheatServer())
		{
			CBitStream& stream = pRawPacket->GetStream();
			CBitStream::CScopedDisableOverflowErrors disableOverflow(stream);
			CSerializedStreamReader reader(stream);
			CryStackStringT<char, 512> message;
			SerializedSerialize(reader, "message", message);
			if (!message.empty() && !stream.GetOverflowed())
			{
				pAntiCheatServer->OnReceivedClientMessage(shared_from_this(), eastl::basic_string_view<char>(message.data(), message.length()));
			}
		}
		break;
	default:
		break;
	}
}

void CNetChannel::SendAntiCheatPacket(EPacketType packetType, const eastl::basic_string_view<char>& message)
{
	CPacket packet(packetType);
	CBitStream& stream = packet.GetStream();
	stream.WriteVarInt(message.length());
	for (size_t i = 0; i < message.length(); ++i)
	{
		stream.WriteByte(static_cast<uint8_t>(message[i]));
	}

	if (stream.GetOverflowed())
	{
		CIG_TRACE_ERROR(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"SendAntiCheatPacket",
			"Message size of $$ is exceeding the max size of $$",
			static_cast<int32_t>(message.length()),
			static_cast<int32_t>(stream.GetBufferBits() >> 3));
		return;
	}

	Send(packet);
}

void CNetChannel::ProcessAntiCheatServer(CBitStream& stream)
{
	CRY_ASSERT_MESSAGE(!IsLocal(), "Should not be called in single player");
	if (CAntiCheatClient* pAntiCheatClient = CNetwork::Get()->GetAntiCheatClient_Internal())
	{
		CSerializedStreamReader reader(stream);
		CryStackStringT<char, 512> message;
		SerializedSerialize(reader, "message", message);
		if (!message.empty() && !stream.GetOverflowed())
		{
			pAntiCheatClient->OnReceivedServerMessage(eastl::basic_string_view<char>(message.data(), message.length()));
		}
	}
}

void CNetChannel::ConnectTimerCallback(CTimeValue asyncExpiryTime)
{
	if (m_status.load() != EChannelStatus::Connecting)
	{
		return;
	}

	SendConnectRequest();
	const float resendTimeout = CNetCVars::Get().net_chan_connection_resend_timeout;
	QueueTimerCallback(
		ETimerCallbackFlag::Connect,
		m_lastSendTime + CTimeValue::FromSeconds(resendTimeout),
		&CNetChannel::ConnectTimerCallback);
}

void CNetChannel::SendConnectRequest()
{
	CPacket packet(EPacketType::ConnectRequest);
	CBitStream& stream = packet.GetStream();
	CSerializedStreamWriter writer(stream);

	if (!gEnv->bOnline)
	{
		stream.Write(uint32_t(0x8B4148B8u));
		SerializedSerialize(writer, "nickname", m_params.m_info.m_nickname);
	}
	else if (!gEnv->bDedicated)
	{
		stream.Write(uint32_t(0xDD3A1EE6u));
		SerializedSerialize(writer, "sessionGuid", m_params.m_info.m_sessionGuid);
	}
	else
	{
		stream.Write(uint32_t(0x794FE654u));
		SerializedSerialize(writer, "sessionGuid", m_params.m_info.m_sessionGuid);
		CryStringT<char> serviceId(gEnv->pSystem->GetLocalSession());
		SerializedSerialize(writer, "service_id", serviceId);
		SNetworkNodeId localNodeId = CNetwork::Get()->GetLocalNetworkNodeId();
		SerializedSerialize(writer, "m_val", localNodeId.m_val);
	}

	const SEllipticCurvePublicKey encPubKey = m_encryptionKeyExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(encPubKey.key[i]);
	}

	const SEllipticCurvePublicKey decPubKey = m_decryptionKeyExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(decPubKey.key[i]);
	}

	const SEllipticCurvePublicKey ivPubKey = m_initializationVectorExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(ivPubKey.key[i]);
	}

	if (!m_isLocal)
	{
		if (CAntiCheatClient* pAntiCheatClient = CNetwork::Get()->GetAntiCheatClient_Internal())
		{
			pAntiCheatClient->MarkInitialized();
			const eastl::basic_string_view<char> userId = pAntiCheatClient->GetUserId();
			if (!userId.empty())
			{
				stream.WriteVarInt(userId.length());
				for (size_t i = 0; i < userId.length(); ++i)
				{
					stream.WriteByte(static_cast<uint8_t>(userId[i]));
				}
			}
		}
	}

	Send(packet);
}

bool CNetChannel::ProcessConnectRequestHeader(
	CNetNub* pNub,
	CNetChannel* pChannel,
	const CNetAddress& remoteIp,
	CPacket& packet,
	CryStringT<char>& sessionGuidOut,
	SNetworkNodeId& nodeIdOut,
	CryStringT<char>& serviceIdOut)
{
	CBitStream& stream = packet.GetStream();
	CBitStream::CScopedDisableOverflowErrors disableOverflow(stream);
	CSerializedStreamReader reader(stream);

	uint32_t identifier = 0;
	stream.Read(identifier);

	if (identifier == 0x794FE654u)
	{
		if (!gEnv->bOnline)
		{
			return false;
		}
		SerializedSerialize(reader, "sessionGuid", sessionGuidOut);
		SerializedSerialize(reader, "service_id", serviceIdOut);
		SerializedSerialize(reader, "m_val", nodeIdOut.m_val);
	}
	else if (identifier == 0x8B4148B8u)
	{
		if (gEnv->bOnline || gEnv->pPlayerSessionManager_Deprecated == nullptr)
		{
			return false;
		}
		CryStringT<char> nickname;
		SerializedSerialize(reader, "nickname", nickname);
		if (gEnv->bClient)
		{
			const SPlayerSessionInfo_Deprecated localInfo = gEnv->pPlayerSessionManager_Deprecated->GetLocalSessionInfo();
			sessionGuidOut = localInfo.sessionToken;
		}
		else if (!stream.GetOverflowed())
		{
			SPlayerSessionInfo_Deprecated sessionInfo;
			gEnv->pPlayerSessionManager_Deprecated->GenerateOfflineSession(nickname, sessionInfo);
			gEnv->pPlayerSessionManager_Deprecated->RemoteSessionStart(sessionInfo);

			SIncomingConnectionParams incomingParams;
			incomingParams.m_info.m_sessionGuid = sessionInfo.sessionToken;
			incomingParams.m_info.m_remoteNodeId.m_val.lopart = sessionInfo.accountId;
			incomingParams.m_info.m_remoteNodeId.m_val.hipart = 0;
			incomingParams.m_info.m_accountId = sessionInfo.accountId;
			incomingParams.m_info.m_playerGEID = sessionInfo.playerGEID;
			incomingParams.m_info.m_nickname = sessionInfo.nickname;
			sessionGuidOut = incomingParams.m_info.m_sessionGuid;
			pNub->ExpectIncomingConnection(incomingParams);
		}
	}
	else if (identifier == 0xDD3A1EE6u)
	{
		if (!gEnv->bOnline)
		{
			return false;
		}
		SerializedSerialize(reader, "sessionGuid", sessionGuidOut);
	}
	else
	{
		const CryStringT<char> addrStr = remoteIp.ToString();
		CRY_ASSERT_MESSAGE(
			false,
			"Received unexpected identifier %d, from %s, to channel %p, bitPos %zu, bufferBits%zu",
			static_cast<int32_t>(identifier),
			addrStr.c_str(),
			pChannel,
			stream.GetBitPos(),
			stream.GetBufferBits());
		return false;
	}

	return !stream.GetOverflowed();
}

void CNetChannel::ProcessConnectRequestBody(std::unique_ptr<CPacket>&& pPacket)
{
	CPacket* const pRawPacket = pPacket.get();
	CBitStream& stream = pRawPacket->GetStream();
	CRY_ASSERT_MESSAGE(stream.GetBitPos() != 0, "Must call ProcessConnectRequestHeader first");

	CBitStream::CScopedDisableOverflowErrors disableOverflow(stream);
	CSerializedStreamReader reader(stream);

	SEllipticCurvePublicKey remoteEncKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteEncKey.key[i]);
	}

	SEllipticCurvePublicKey remoteDecKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteDecKey.key[i]);
	}

	SEllipticCurvePublicKey remoteIvKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteIvKey.key[i]);
	}

	if (stream.GetOverflowed())
	{
		Disconnect(SDisconnectionInfo(eDC_KeyExchangeConnectRequestStreamOverflow, "Stream overflowed reading connect request encryption key exchange"));
		return;
	}

	CigOptionalErrorResult<SDisconnectionInfo> keyResult = m_decryptionKeyExchange.CalculateSharedKey(remoteEncKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	keyResult = m_encryptionKeyExchange.CalculateSharedKey(remoteDecKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	keyResult = m_initializationVectorExchange.CalculateSharedKey(remoteIvKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	if ((m_pReplicationView == nullptr || m_pReplicationView->GetRemoteHostType() == EHostType::GameClient)
		&& !m_bIsClientConnectedToAntiCheatServer
		&& !m_isLocal)
	{
		if (CAntiCheatServer* pAntiCheatServer = CNetwork::Get()->GetAntiCheatServer())
		{
			CryStackStringT<char, 512> userId;
			if (!stream.AtEnd())
			{
				SerializedSerialize(reader, "userId", userId);
				if (stream.GetOverflowed() && !userId.empty())
				{
					userId.clear();
				}
			}
			pAntiCheatServer->OnClientConnected(shared_from_this(), eastl::basic_string_view<char>(userId.data(), userId.length()));
			m_bIsClientConnectedToAntiCheatServer = true;
		}
	}

	SendConnectAck();
}

void CNetChannel::SendConnectAck()
{
	if (m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	CPacket packet(EPacketType::ConnectAck);
	CBitStream& stream = packet.GetStream();

	const SEllipticCurvePublicKey decPubKey = m_decryptionKeyExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(decPubKey.key[i]);
	}

	const SEllipticCurvePublicKey encPubKey = m_encryptionKeyExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(encPubKey.key[i]);
	}

	const SEllipticCurvePublicKey ivPubKey = m_initializationVectorExchange.GetPublicKey();
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.WriteByte(ivPubKey.key[i]);
	}

	stream.WriteBit(gEnv->bIsService);

	WriteAdmissionToken(packet);
	if (SendToSocket(packet) == static_cast<ESocketResult>(0) || packet.GetFrameType() >= EPacketType::NUM_PACKET_TYPES || stream.GetOverflowed())
	{
		CompleteConnection();
	}
}

void CNetChannel::ProcessConnectAck(std::unique_ptr<CPacket>&& pPacket)
{
	if (m_status.load() != EChannelStatus::Connecting)
	{
		return;
	}

	CBitStream& stream = pPacket->GetStream();
	CBitStream::CScopedDisableOverflowErrors disableOverflow(stream);

	SEllipticCurvePublicKey remoteEncKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteEncKey.key[i]);
	}

	SEllipticCurvePublicKey remoteDecKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteDecKey.key[i]);
	}

	SEllipticCurvePublicKey remoteIvKey = {};
	for (size_t i = 0; i < SEllipticCurvePublicKey::KEY_SIZE; ++i)
	{
		stream.ReadByte(remoteIvKey.key[i]);
	}

	bool isServerMeshEnabled = false;
	stream.ReadBit(isServerMeshEnabled);
	m_pNub->m_isServerMeshEnabled = isServerMeshEnabled;

	if (stream.GetOverflowed())
	{
		Disconnect(SDisconnectionInfo(eDC_KeyExchangeConnectAckStreamOverflow, "Stream overflowed reading connect ack encryption key exchange"));
		return;
	}

	CigOptionalErrorResult<SDisconnectionInfo> keyResult = m_encryptionKeyExchange.CalculateSharedKey(remoteEncKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	keyResult = m_decryptionKeyExchange.CalculateSharedKey(remoteDecKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	keyResult = m_initializationVectorExchange.CalculateSharedKey(remoteIvKey);
	if (!keyResult)
	{
		Disconnect(std::move(keyResult.GetError()));
		return;
	}

	CompleteConnection();
	if (!m_isLocal)
	{
		if (CAntiCheatClient* pAntiCheatClient = CNetwork::Get()->GetAntiCheatClient_Internal())
		{
			pAntiCheatClient->OnConnectedToServer(shared_from_this());
		}
	}
}

void CNetChannel::CompleteConnection()
{
	if (m_status.load() != EChannelStatus::Connecting
		|| !m_encryptionKeyExchange.IsSharedKeyValid()
		|| !m_decryptionKeyExchange.IsSharedKeyValid()
		|| !m_initializationVectorExchange.IsSharedKeyValid())
	{
		return;
	}

	m_encryptionKeyExchange.OnExchangeComplete();
	m_decryptionKeyExchange.OnExchangeComplete();
	m_initializationVectorExchange.OnExchangeComplete();

	const SEncryptionKey& sharedIv = m_initializationVectorExchange.GetSharedKey();
	std::memcpy(&m_arrEncInitVector, &sharedIv, sizeof(SInitVector));
	std::memcpy(&m_arrDecInitVector, &sharedIv, sizeof(SInitVector));

	m_pEncrypter = ICrypto::Create(m_encryptionKeyExchange.GetSharedKey());
	m_pDecrypter = ICrypto::Create(m_decryptionKeyExchange.GetSharedKey());

	m_status.store(EChannelStatus::Connected);

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
		"Channel Connection Complete",
		"map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$",
		cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
		cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
		static_cast<uint32_t>(m_connectionId.m_index),
		static_cast<uint32_t>(m_connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
		static_cast<float>(uptime.GetSecondsAsDouble()));

	if (!m_isLocal)
	{
		PingTimerCallback(m_initTime);
		KeepAliveTimerCallback(m_initTime);
		UpdateStatsTimerCallback(m_initTime);
		CompressionStatsTimerCallback(m_initTime);
	}
}

void CNetChannel::KeepAliveTimerCallback(CTimeValue asyncExpiryTime)
{
	const float keepAliveTimeout = CNetCVars::Get().net_chan_keepalive_timeout;
	if (keepAliveTimeout <= 0.0f || m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	const CTimeValue interval = CTimeValue::FromSeconds(keepAliveTimeout);
	CTimeValue nextTimeout = m_lastSendTime + interval;
	if (asyncTime >= nextTimeout)
	{
		SendEmptyPacketOfType(EPacketType::KeepAlive);
		nextTimeout = m_lastSendTime + interval;
	}

	QueueTimerCallback(ETimerCallbackFlag::KeepAlive, nextTimeout, &CNetChannel::KeepAliveTimerCallback);
}

void CNetChannel::InactivityTimerCallback(CTimeValue asyncExpiryTime)
{
	const float inactivityTimeout = CNetCVars::Get().net_chan_inactivity_timeout;
	if (inactivityTimeout <= 0.0f || m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::InactivityTimerCallback(class CTimeValue)");
	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	const CTimeValue nextTimeout = m_lastRecvTime + CTimeValue::FromSeconds(inactivityTimeout);
	if (asyncTime >= nextTimeout)
	{
		const float timeSinceRecv = std::max(0.0f, static_cast<float>((asyncTime - m_lastRecvTime).GetSecondsAsDouble()));
		Disconnect(SDisconnectionInfo(
			eDC_Timeout,
			"CNetChannel::InactivityTimerCallback connection has timed out (timeSinceRecv %f > net_inactivitytimeout %f)",
			timeSinceRecv,
			inactivityTimeout));
		OnDisconnectionCompleted();
	}
	else
	{
		QueueTimerCallback(ETimerCallbackFlag::Inactivity, nextTimeout, &CNetChannel::InactivityTimerCallback);
	}
}

static void ParseDisconnectEntry(const SDisconnectionInfo& disconnection)
{
	if (disconnection.m_debugReason.empty() || disconnection.m_cause != eDC_SerializedComponentMismatch)
	{
		return;
	}

	CryStringT<char> loweredReason = disconnection.m_debugReason;
	for (size_t i = 0; i < loweredReason.length(); ++i)
	{
		loweredReason[i] = static_cast<char>(std::tolower(static_cast<unsigned char>(loweredReason[i])));
	}

	const char* const keywords[4] = { "entity_id", "entityid", "eid", "hostid" };
	std::vector<std::pair<size_t, uint64_t>, TempAllocator<std::pair<size_t, uint64_t>>> entries;
	for (const char* const keyword : keywords)
	{
		for (size_t pos = loweredReason.find(keyword, 0); pos != CryStringT<char>::npos; )
		{
			const size_t delim = loweredReason.find_first_of("[(=", pos);
			if (delim == CryStringT<char>::npos)
			{
				break;
			}
			const size_t valueStart = delim + 1;
			char* endPtr = nullptr;
			const uint64_t parsedId = std::strtoull(&loweredReason[valueStart], &endPtr, 0);
			if (parsedId != 0)
			{
				entries.emplace_back(valueStart, parsedId);
				pos = endPtr != nullptr ? valueStart + static_cast<size_t>(endPtr - loweredReason.c_str()) : valueStart;
			}
			else
			{
				pos = valueStart;
			}
			pos = loweredReason.find(keyword, pos);
		}
	}

	std::sort(
		entries.begin(),
		entries.end(),
		[](const std::pair<size_t, uint64_t>& a, const std::pair<size_t, uint64_t>& b)
		{
			return a.second < b.second;
		});

	entries.erase(
		std::unique(
			entries.begin(),
			entries.end(),
			[](const std::pair<size_t, uint64_t>& a, const std::pair<size_t, uint64_t>& b)
			{
				return a.second == b.second;
			}),
		entries.end());

	std::sort(
		entries.begin(),
		entries.end(),
		[](const std::pair<size_t, uint64_t>& a, const std::pair<size_t, uint64_t>& b)
		{
			return a.first < b.first;
		});

	for (const std::pair<size_t, uint64_t>& entry : entries)
	{
		CryStringT<char> cmd;
		cmd.Format("sc_dump %llu", entry.second);
		gEnv->pConsole->ExecuteString(cmd.c_str(), false, false, 0);
	}
}

void CNetChannel::Disconnect(SDisconnectionInfo&& disconnection)
{
	EChannelStatus expectedStatus = m_status.load();
	while (expectedStatus < EChannelStatus::Disconnecting)
	{
		if (m_status.compare_exchange_weak(expectedStatus, EChannelStatus::Disconnecting))
		{
			STraceScope traceScope(disconnection.m_traceId);

			const ESeverity severity = DisconnectCauseIsError(disconnection.m_cause) ? ESeverity::Warning : ESeverity::Notice;

			CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
			if (uptime < CTimeValue(int64_t(0)))
			{
				uptime = CTimeValue(int64_t(0));
			}

			CIG_TRACE_LOG(
				severity,
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Disconnection },
				"Channel Disconnected",
				"cause=$$ reason=\"$$\" frame=$$ isRemote=$$ map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$",
				disconnection.m_cause,
				cigTraceFld_text<cigTraceFldDef_Reason>(disconnection.m_debugReason.c_str()),
				static_cast<uint32_t>(gEnv->_real_nMainFrameID),
				cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(disconnection.m_raisedRemotely, "isRemote"),
				cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
				cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
				cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
				static_cast<uint32_t>(m_connectionId.m_index),
				static_cast<uint32_t>(m_connectionId.m_salt),
				cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
				cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
				cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
				cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
				static_cast<float>(uptime.GetSecondsAsDouble()));

			m_disconnectionInfo.emplace(std::move(disconnection));
			SendDisconnect();

			std::weak_ptr<CNetChannel> pWeakThis = weak_from_this();
			m_pNub->OnChannelBeginDisconnect(
				[pWeakThis]()
				{
					if (const std::shared_ptr<CNetChannel> pChannel = pWeakThis.lock())
					{
						pChannel->DisconnectImpl();
					}
				});
			return;
		}
	}
}

void CNetChannel::DisconnectImpl()
{
	CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::DisconnectImpl(void)");
	CRY_ASSERT(IsSuicidal());

	const SDisconnectionInfo& disconnection = m_disconnectionInfo.value();
	STraceScope traceScope(disconnection.m_traceId);

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	CIG_TRACE_NOTICE(
		{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway, ETraceTag::Disconnection },
		"Channel Process Disconnection",
		"cause=$$ reason=\"$$\" frame=$$ isRemote=$$ map=\"$$\" gamerules=\"$$\" hostType=\"$$\" remoteAddr=$$ localAddr=$$ connection={$$, $$} session=$$ node_id=$$ nickname=\"$$\" playerGEID=$$ uptime_secs=$$",
		disconnection.m_cause,
		cigTraceFld_text<cigTraceFldDef_Reason>(disconnection.m_debugReason.c_str()),
		static_cast<uint32_t>(gEnv->_real_nMainFrameID),
		cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>(disconnection.m_raisedRemotely, "isRemote"),
		cigTraceFld_text<cigTraceFldDef_Mapname>(GetMapName()),
		cigTraceFld_text<cigTraceFldDef_Gamerules>(GetGameRules()),
		cigTraceFld_text<cigTraceFldDef_Text>(GetHostTypeAsString(m_remoteHostType), "hostType"),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_channelName.c_str()),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_pSocket->GetBoundAddressString().c_str()),
		static_cast<uint32_t>(m_connectionId.m_index),
		static_cast<uint32_t>(m_connectionId.m_salt),
		cigTraceFld_text<cigTraceFldDef_SessionId>(m_params.m_info.m_sessionGuid.c_str()),
		cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(m_params.m_info.m_remoteNodeId.m_val),
		cigTraceFld_text<cigTraceFldDef_Nickname>(m_params.m_info.m_nickname.c_str()),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(m_params.m_info.m_playerGEID),
		static_cast<float>(uptime.GetSecondsAsDouble()));

	ParseDisconnectEntry(disconnection);
	SendDisconnectionAnalytics(disconnection);

	if (gEnv->bDedicated)
	{
		if (ICIGServicesInternal* pServices = gEnv->pCIGServices->GetInternal())
		{
			if (IShardSupervisorService* pShard = pServices->GetShardSupervisorService())
			{
				pShard->OnDisconnectedFromShard(m_params.m_info.m_sessionGuid, disconnection, false);
			}
		}
	}

	if (!m_isLocal)
	{
		if (CAntiCheatServer* pAntiCheatServer = CNetwork::Get()->GetAntiCheatServer())
		{
			if (m_pReplicationView != nullptr
				&& m_pReplicationView->GetRemoteHostType() == EHostType::GameClient
				&& m_bIsClientConnectedToAntiCheatServer)
			{
				pAntiCheatServer->OnClientDisconnected(shared_from_this());
				m_bIsClientConnectedToAntiCheatServer = false;
			}
		}
		else if (CAntiCheatClient* pAntiCheatClient = CNetwork::Get()->GetAntiCheatClient_Internal())
		{
			pAntiCheatClient->OnDisconnectedFromServer();
		}
	}

	if (m_pReplicationView != nullptr)
	{
		m_pReplicationView->OnChannelDestroyed(static_cast<EDisconnectionCause>(disconnection.m_cause));
		m_pReplicationView.reset();
	}

	if (m_pGameChannel != nullptr)
	{
		m_pNub->OnReleaseGameChannel(shared_from_this());
	}

	const float disconnectTimeout = CNetCVars::Get().net_chan_disconnect_timeout;
	if (!m_isLocal && disconnectTimeout > 0.0f && disconnection.m_cause != eDC_ConnectionReset)
	{
		if (m_status.load() == EChannelStatus::Disconnecting)
		{
			const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
			DisconnectResendTimerCallback(asyncTime);
			QueueTimerCallback(
				ETimerCallbackFlag::DisconnectTimeout,
				asyncTime + CTimeValue::FromSeconds(disconnectTimeout),
				&CNetChannel::DisconnectTimerCallback);
		}
	}
	else
	{
		OnDisconnectionCompleted();
	}
}

void CNetChannel::DisconnectTimerCallback(CTimeValue asyncExpiryTime)
{
	CRY_ASSERT(IsSuicidal());
	if (m_status.load() != EChannelStatus::Disconnected)
	{
		OnDisconnectionCompleted();
	}
}

void CNetChannel::DisconnectResendTimerCallback(CTimeValue asyncExpiryTime)
{
	CRY_ASSERT(IsSuicidal());
	if (m_status.load() == EChannelStatus::Disconnected)
	{
		return;
	}

	const CNetCVars& netCVars = CNetCVars::Get();
	const float rttScaled = m_ping.GetAverage() * netCVars.net_chan_disconnect_resend_rtt;
	float resendInterval = netCVars.net_chan_disconnect_resend_min_timeout;
	if (resendInterval <= rttScaled)
	{
		resendInterval = std::min(rttScaled, netCVars.net_chan_disconnect_resend_max_timeout);
	}

	const CTimeValue asyncTime = gEnv->pTimer->GetAsyncTime();
	const CTimeValue interval = CTimeValue::FromSeconds(resendInterval);
	CTimeValue nextTimeout = m_lastSendTime + interval;
	if (asyncTime >= nextTimeout)
	{
		SendDisconnect();
		nextTimeout = m_lastSendTime + interval;
	}

	QueueTimerCallback(ETimerCallbackFlag::DisconnectResend, nextTimeout, &CNetChannel::DisconnectResendTimerCallback);
}

void CNetChannel::WriteDisconnectPacket(const SDisconnectionInfo& disconnection, CPacket& packet)
{
	packet = CPacket(EPacketType::Disconnect);
	CBitStream& stream = packet.GetStream();

	stream.Write(disconnection.m_cause);
	for (const uint8_t byte : disconnection.m_traceId.uTraceId)
	{
		stream.WriteByte(byte);
	}
	for (const uint8_t byte : disconnection.m_traceId.uTraceParentId)
	{
		stream.WriteByte(byte);
	}
	for (const uint8_t byte : disconnection.m_traceId.uSpanId)
	{
		stream.WriteByte(byte);
	}
	for (const uint8_t byte : disconnection.m_traceId.uParentSpanId)
	{
		stream.WriteByte(byte);
	}

	const uint16_t maxChars = static_cast<uint16_t>(((stream.GetBufferBits() - stream.GetBitPos()) >> 3) - 2);
	const uint16_t reasonLen = static_cast<uint16_t>(disconnection.m_debugReason.length());
	const uint16_t writeLen = reasonLen < maxChars ? reasonLen : maxChars;
	for (uint16_t i = 0; i < writeLen; ++i)
	{
		const unsigned char ch = static_cast<unsigned char>(disconnection.m_debugReason[i]);
		char outChar = '*';
		if (std::isprint(ch) != 0)
		{
			if (ch == '"')
			{
				outChar = '\'';
			}
			else if (ch == '%' || ch == '\\')
			{
				outChar = '#';
			}
			else
			{
				outChar = static_cast<char>(ch);
			}
		}
		stream.WriteByte(static_cast<uint8_t>(outChar));
	}

	CRY_ASSERT(!stream.GetOverflowed());
}

void CNetChannel::SendDisconnect()
{
	if (!m_disconnectionInfo.has_value())
	{
		return;
	}

	const SDisconnectionInfo& disconnection = m_disconnectionInfo.value();
	if (disconnection.m_cause == eDC_ConnectionReset
		|| ((!gEnv->bDedicated && !gEnv->bIsService) && m_status.load() == EChannelStatus::Connecting)
		|| disconnection.m_raisedRemotely)
	{
		return;
	}

	CPacket packet;
	WriteDisconnectPacket(disconnection, packet);
	Send(packet);
}

void CNetChannel::ProcessDisconnect(std::unique_ptr<CPacket>&& pPacket)
{
	CBitStream& stream = pPacket->GetStream();
	int32_t cause = 0;
	stream.Read(cause);

	CSerializedStreamReader reader(stream);
	STraceId traceId;
	SerializedSerialize(reader, traceId);

	if (stream.GetOverflowed())
	{
		return;
	}

	const uint16_t remainingBytes = static_cast<uint16_t>((stream.GetBufferBits() - stream.GetBitPos()) >> 3);
	CryStringT<char> debugReason;
	debugReason.reserve(static_cast<size_t>(remainingBytes) + 20);
	debugReason = "Remote Disconnect - ";

	if (remainingBytes != 0)
	{
		for (uint16_t i = 0; i < remainingBytes; ++i)
		{
			uint8_t ch = 0;
			stream.ReadByte(ch);
			char sanitized = '*';
			if (std::isprint(ch) != 0)
			{
				if (ch == '"')
				{
					sanitized = '\'';
				}
				else if (ch == '%' || ch == '\\')
				{
					sanitized = '#';
				}
				else
				{
					sanitized = static_cast<char>(ch);
				}
			}
			debugReason += sanitized;
		}
	}
	else
	{
		debugReason += "No reason";
	}

	CRY_ASSERT(!stream.GetOverflowed());
	SDisconnectionInfo disconnection(cause, debugReason);
	disconnection.m_raisedRemotely = true;
	Disconnect(std::move(disconnection));
	SendEmptyPacketOfType(EPacketType::DisconnectAck);
}

void CNetChannel::OnDisconnectionCompleted()
{
	if (m_status.load() == EChannelStatus::Disconnected)
	{
		return;
	}

	CRY_ASSERT(m_status.load() == EChannelStatus::Disconnecting);
	m_status.store(EChannelStatus::Disconnected);
	m_pNub->OnChannelDisconnected(shared_from_this());
}

void CNetChannel::SendPing()
{
	CPacket packet(EPacketType::Ping);
	CSerializedStreamWriter writer(packet.GetStream());
	const CTimeValue pingTime = gEnv->pTimer->GetAsyncTime();
	SerializedSerialize(writer, "pingTime", pingTime);
	Send(packet);
}

void CNetChannel::ProcessPing(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPingPacket)
{
	CSerializedStreamReader reader(pPingPacket->GetStream());
	CTimeValue pingTime;
	SerializedSerialize(reader, "pingTime", pingTime);

	if (pPingPacket->GetStream().GetOverflowed())
	{
		return;
	}

	CPacket packet(EPacketType::Pong);
	CBitStream& stream = packet.GetStream();
	CSerializedStreamWriter writer(stream);

	const CTimeValue processingDelay = gEnv->pTimer->GetAsyncTime() - asyncRecvTime;
	if (processingDelay.GetValue() > 0)
	{
		pingTime += processingDelay;
	}

	stream.Write(pingTime.GetValue());
	const CTimeValue pongTime = gEnv->pTimer->GetPosixTimeRaw();
	SerializedSerialize(writer, "pongTime", pongTime);
	Send(packet);
}

void CNetChannel::ProcessPong(CTimeValue asyncRecvTime, std::unique_ptr<CPacket>&& pPacket)
{
	CSerializedStreamReader reader(pPacket->GetStream());
	CTimeValue pingTime;
	CTimeValue pongTime;
	SerializedSerialize(reader, "pingTime", pingTime);
	SerializedSerialize(reader, "pongTime", pongTime);

	if (pPacket->GetStream().GetOverflowed())
	{
		return;
	}

	if (asyncRecvTime <= pingTime)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"InvalidPing",
			"Impossible latency ignored. PingSendTime:$$ PongRecvTime:$$",
			cig_trace::details::SField_float<cigTraceFldDef_Time>(static_cast<double>(pingTime.GetValue())),
			cig_trace::details::SField_float<cigTraceFldDef_Time>(static_cast<double>(asyncRecvTime.GetValue())));
		return;
	}

	const float rttSeconds = static_cast<float>((asyncRecvTime - pingTime).GetSecondsAsDouble());
	m_ping.AddSample(rttSeconds);
	if (!m_isLocal && gEnv->bClient)
	{
		gEnv->pTimer->UpdateServerTimeSync(pingTime.GetValue(), pongTime.GetValue(), asyncRecvTime.GetValue());
	}
}

void CNetChannel::CompressionStatsTimerCallback(CTimeValue asyncExpiryTime)
{
	const float interval = CNetCVars::Get().net_compress_analytics_interval;
	if (interval <= 0.0f || m_status.load() >= EChannelStatus::Disconnecting)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::CompressionStatsTimerCallback(class CTimeValue)");

	if (m_compressionStats.m_numPackets != 0)
	{
		const int64_t ticks = std::max<int64_t>(1, m_compressionStats.m_totalTicks);
		const float totalTime = static_cast<float>(gEnv->pTimer->TicksToSeconds(ticks));
		const float compressionRatio = static_cast<float>(m_compressionStats.m_uncompressedBytes) / static_cast<float>(m_compressionStats.m_compressedBytes);

		Analytics::SAnalyticsData analytics;
		analytics.AddKeyValue("toHostname", m_channelName.c_str());
		analytics.AddKeyValue("totalTime", totalTime);
		analytics.AddKeyValue("numPackets", m_compressionStats.m_numPackets);
		analytics.AddKeyValue("compressedBytes", m_compressionStats.m_compressedBytes);
		analytics.AddKeyValue("uncompressedBytes", m_compressionStats.m_uncompressedBytes);
		analytics.AddKeyValue("compressionRatio", compressionRatio);
		gEnv->pAnalytics->Event("void __cdecl CNetChannel::CompressionStatsTimerCallback(class CTimeValue)", "Net.Packet.Compression", analytics);

		m_compressionStats = SEndpointPacketCompressionStats();
	}

	if (m_decompressionStats.m_numPackets != 0)
	{
		const int64_t ticks = std::max<int64_t>(1, m_decompressionStats.m_totalTicks);
		const float totalTime = static_cast<float>(gEnv->pTimer->TicksToSeconds(ticks));
		const float compressionRatio = static_cast<float>(m_decompressionStats.m_uncompressedBytes) / static_cast<float>(m_decompressionStats.m_compressedBytes);

		Analytics::SAnalyticsData analytics;
		analytics.AddKeyValue("fromHostname", m_channelName.c_str());
		analytics.AddKeyValue("totalTime", totalTime);
		analytics.AddKeyValue("numPackets", m_decompressionStats.m_numPackets);
		analytics.AddKeyValue("compressedBytes", m_decompressionStats.m_compressedBytes);
		analytics.AddKeyValue("uncompressedBytes", m_decompressionStats.m_uncompressedBytes);
		analytics.AddKeyValue("compressionRatio", compressionRatio);
		gEnv->pAnalytics->Event("void __cdecl CNetChannel::CompressionStatsTimerCallback(class CTimeValue)", "Net.Packet.Decompression", analytics);

		m_decompressionStats = SEndpointPacketCompressionStats();
	}

	QueueTimerCallback(
		ETimerCallbackFlag::CompressionStats,
		gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(interval),
		&CNetChannel::CompressionStatsTimerCallback);
}

bool CNetChannel::IsLocal() const
{
	return m_isLocal;
}

bool CNetChannel::IsConnectionEstablished() const
{
	return m_status.load() != EChannelStatus::Connecting;
}

void CNetChannel::NetDumpConnection(INetDumpLogger& logger)
{
	CryAutoLock<CIGCriticalSection> lock(m_channelLock, "void __cdecl CNetChannel::NetDumpConnection(struct INetDumpLogger &)");

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	const SPacketRateStats sentStats = m_sentPacketCalculator.GetStatistics(gEnv->pTimer->GetAsyncTime());

	logger.Log("    Connection:");
	logger.Log("      Socket address:        %s", m_channelName.c_str());
	logger.Log("      Node id:               %s", CryGUID::Destruct(m_params.m_info.m_remoteNodeId.m_val).c_str());
	logger.Log("      Uptime (s):            %.3f", static_cast<double>(static_cast<float>(uptime.GetSecondsAsDouble())));
	logger.Log("      bandwidthUp (Mbps):    %.3f", static_cast<double>(m_statistics.m_bitsPerSecondUp / 1000000.0f));
	logger.Log("      bandwidthDown (Mbps):  %.3f", static_cast<double>(m_statistics.m_bitsPerSecondDown / 1000000.0f));
	logger.Log("      ping (ms):             %.3f", static_cast<double>(m_ping.GetLast() * 1000.0f));
	logger.Log("      loss (%%):             %.1f", static_cast<double>(sentStats.m_lossRate * 100.0f));
	logger.Log("      Player NickName:       %s", m_params.m_info.m_nickname.c_str());
	logger.Log("      Player PlayerGEID:     %llu", m_params.m_info.m_playerGEID.m_value);
}

void CNetChannel::SendDisconnectionAnalytics(const SDisconnectionInfo& disconnection)
{
	if (m_isLocal)
	{
		return;
	}

	if (!gEnv->bClient)
	{
		if (m_pReplicationView == nullptr || m_pReplicationView->GetRemoteHostType() != EHostType::GameClient)
		{
			return;
		}
	}

	CTimeValue uptime = gEnv->pTimer->GetAsyncTime() - m_initTime;
	if (uptime < CTimeValue(int64_t(0)))
	{
		uptime = CTimeValue(int64_t(0));
	}

	const char* const eventName = gEnv->bClient ? "net_disconnect" : "RemoteClientSessionEnd";

	Analytics::SAnalyticsData analytics;
	analytics.AddKeyValue("tmid_TMId", m_params.m_info.m_playerGEID);
	analytics.AddKeyValue("HeapAccountID", m_params.m_info.m_accountId);
	analytics.AddKeyValue("cause", disconnection.m_cause);
	analytics.AddKeyValue("uptime", static_cast<float>(uptime.GetSecondsAsDouble()));
	analytics.AddKeyValue("reason", disconnection.m_debugReason.c_str());
	analytics.AddKeyValue("remote", disconnection.m_raisedRemotely);
	gEnv->pAnalytics->Event("void __cdecl CNetChannel::SendDisconnectionAnalytics(const struct SDisconnectionInfo &)", eventName, analytics);
}
