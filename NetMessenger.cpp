#include "StdAfx.h"
#include "NetMessenger.h"
#include "Network.h"
#include "Replication/ReplicationLayer.h"

#include <Serialized/BitStream.h>
#include <Serialized/ISerializedRegistry.h>
#include <Serialized/SerializedStreamReader.h>
#include <utility>

void CNetMessenger::EnableRegistration()
{
	m_bRegAllowed = true;
	m_messageMapHash = 0;
}

std::unordered_map<uint32_t, INetMessenger::IHandlerBase*>* CNetMessenger::GetHandlerMap()
{
	if (!m_bRegAllowed)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication },
			"NetMessengerRegistrationBlocked",
			"Game code is attempting to register/unregister a message handler while the network is active (i.e. a NetNub exists). You can only register/unregister your handlers when the network is inactive.");
		return nullptr;
	}

	m_mapLock.Lock(
		"class std::unordered_map<unsigned int,struct INetMessenger::IHandlerBase *,struct std::hash<unsigned int>,struct std::equal_to<unsigned int>,class std::allocator<struct std::pair<unsigned int const ,struct INetMessenger::IHandlerBase *> > > *__cdecl CNetMessenger::GetHandlerMap(void)",
		true);
	return &m_handlerMap;
}

void CNetMessenger::ReleaseHandlerMap()
{
	m_mapLock.Unlock();
}

ENetSendResult CNetMessenger::SendMessage_Internal(uint32_t msgId, CSerializedBuffer&& buffer, const SNetworkNodeId& toNodeId)
{
	if (m_bRegAllowed)
	{
		return ENetSendResult::eNSR_NOT_NOW;
	}

	const std::unordered_map<uint32_t, INetMessenger::IHandlerBase*>::const_iterator it = m_handlerMap.find(msgId);
	if (it == m_handlerMap.end())
	{
		return ENetSendResult::eNSR_UNKNOWN_MESSAGE_TYPE;
	}

	const ENetMessageRule rule = it->second->GetRule();
	EGameNetMsgSendMode sendMode = EGameNetMsgSendMode::eGNMSM_CLIENT_TO_SERVER;

	if (gEnv->bServer)
	{
		if (gEnv->bClient)
		{
			return ENetSendResult::eNSR_SINGLE_PLAYER_UNSUPPORTED;
		}

		if (toNodeId == CNetwork::s_pThis->GetLocalNetworkNodeId())
		{
			return ENetSendResult::eNSR_SEND_TO_SELF_UNSUPPORTED;
		}

		if (rule != ENetMessageRule::eNMR_SERVER_SEND_CLIENT_RECV && rule != ENetMessageRule::eNMR_SERVER_SENDRECV_CLIENT_SENDRECV)
		{
			return ENetSendResult::eNSR_RULE_VIOLATION;
		}

		sendMode = (toNodeId != SNetworkNodeId{})
			? EGameNetMsgSendMode::eGNMSM_SERVER_TO_CLIENT
			: EGameNetMsgSendMode::eGNMSM_SERVER_BROADCAST;
	}
	else
	{
		if (toNodeId == CNetwork::s_pThis->GetLocalClientNetworkNodeId())
		{
			return ENetSendResult::eNSR_SEND_TO_SELF_UNSUPPORTED;
		}

		if (toNodeId != SNetworkNodeId{})
		{
			return ENetSendResult::eNSR_SEND_METHOD_UNSUPPORTED;
		}

		if (rule != ENetMessageRule::eNMR_CLIENT_SEND_SERVER_RECV && rule != ENetMessageRule::eNMR_SERVER_SENDRECV_CLIENT_SENDRECV)
		{
			return ENetSendResult::eNSR_RULE_VIOLATION;
		}
	}

	CNetwork::s_pThis->m_pReplicationLayer_External->SendGameNetMsg(std::move(buffer), toNodeId, sendMode);
	return ENetSendResult::eNSR_OK;
}

void CNetMessenger::RouteMessage(const CSerializedBuffer& buffer, const SNetSenderInfo& fromInfo)
{
	if (m_bRegAllowed)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol },
			"NetMessengerRejectDuringRegistration",
			"A message was sent to us but our NetNub does not exist. Ignoring message.");
		return;
	}

	CBitStream bitStream(const_cast<uint8_t*>(buffer.GetData()), static_cast<uint64_t>(buffer.GetSize()) * 8, false);
	CSerializedStreamReader reader(bitStream);
	const uint32_t msgId = bitStream.ReadAlignedUInt32();

	const std::unordered_map<uint32_t, INetMessenger::IHandlerBase*>::const_iterator it = m_handlerMap.find(msgId);
	if (it == m_handlerMap.end())
	{
		const char* szTypeName = "Unknown";
		if (ISerializedRegistry* pRegistry = gEnv->pSystem->GetISerializedRegistry())
		{
			if (const void* pTypeInfo = pRegistry->GetTypeInfo(msgId))
			{
				szTypeName = *reinterpret_cast<const char* const*>(pTypeInfo);
			}
		}

		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol },
			"NetMessengerRejectNoHandler",
			"A message was sent over but there was no associated handler registered on this side. typeId[$$($$)], nodeId[$$], entityId[$$], readerBufferBits[$$]",
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(msgId),
			cigTraceFld_text<cigTraceFldDef_Text>(szTypeName),
			cigTraceFld_cryGuid<cigTraceFldDef_NetworkNodeId>(fromInfo.networkNodeId.m_val),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(fromInfo.entityId),
			bitStream.GetBufferBitCount());
		return;
	}

	const ENetMessageRule rule = it->second->GetRule();
	if (gEnv->bDedicated)
	{
		if (rule > ENetMessageRule::eNMR_SERVER_SENDRECV_CLIENT_SENDRECV)
		{
			CIG_TRACE_WARNING(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol },
				"NetMessengerRejectDisallowedSend",
				"A message was sent to the server but it violates the ENetMessageRule that the message was registered with.");
			return;
		}
	}
	else if (rule != ENetMessageRule::eNMR_SERVER_SEND_CLIENT_RECV && rule != ENetMessageRule::eNMR_SERVER_SENDRECV_CLIENT_SENDRECV)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Replication, ETraceTag::Protocol },
			"NetMessengerRejectWrongDestination",
			"A message was sent to the client but it violates the ENetMessageRule that the message was registered with.");
		return;
	}

	it->second->Invoke(reader, fromInfo);
}
