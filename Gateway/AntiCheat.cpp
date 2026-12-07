#include "StdAfx.h"
#include "AntiCheat.h"
#include "NetChannel.h"
#include "CigAssert.h"
#include "CigTrace/CigTrace.h"
#include <utility>

bool CAntiCheatClient::SetUserId(const eastl::basic_string_view<char>& userId)
{
	if (userId.empty())
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat UserId Too Late",
			"Trying to set anti-cheat userId too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_localUserId.empty())
	{
		m_localUserId.assign(userId.data(), userId.length());
		return true;
	}

	return false;
}

eastl::basic_string_view<char> CAntiCheatClient::GetUserId() const
{
	CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);
	if (m_localUserId.empty())
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat UserId Not Set",
			"Don't call GetUserId until after calling SetUserId");
		return {};
	}

	return eastl::basic_string_view<char>(m_localUserId.data(), m_localUserId.length());
}

bool CAntiCheatClient::RegisterConnectedToServerCallback(CigFunction<void()>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Connected Callback Registration Too Late",
			"Trying to set anti-cheat server callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_connectedToServerCallback)
	{
		return false;
	}

	m_connectedToServerCallback = std::move(callback);
	return true;
}

bool CAntiCheatClient::RegisterDisconnectedFromServerCallback(CigFunction<void()>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Disconnected Callback Registration Too Late",
			"Trying to set anti-cheat server callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_disconnectedFromServerCallback)
	{
		return false;
	}

	m_disconnectedFromServerCallback = std::move(callback);
	return true;
}

bool CAntiCheatClient::RegisterReceivedServerMessageCallback(CigFunction<void(const eastl::basic_string_view<char>&)>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Server Message Callback Registration Too Late",
			"Trying to set anti-cheat server callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_receivedServerMessageCallback)
	{
		return false;
	}

	m_receivedServerMessageCallback = std::move(callback);
	return true;
}

bool CAntiCheatClient::SendMessageToServer(const eastl::basic_string_view<char>& message)
{
	if (message.empty())
	{
		CRY_ASSERT_MESSAGE(false, "Empty message");
		return false;
	}

	if (message.length() > 512)
	{
		CRY_ASSERT_MESSAGE(false, "Message too long");
		return false;
	}

	CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);
	const std::shared_ptr<CNetChannel> pChannel = m_pChannel.lock();
	if (pChannel != nullptr && pChannel->m_status.load() < CNetChannel::EChannelStatus::Disconnecting)
	{
		pChannel->SendAntiCheatPacket(EPacketType::AntiCheatClient, message);
		return true;
	}

	CRY_ASSERT_MESSAGE(false, "No channel");
	return false;
}

bool CAntiCheatServer::RegisterClientConnectedCallback(
	CigFunction<void(int, const eastl::basic_string_view<char>&, const eastl::vector<cig::RSIBadge>&)>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Connected Callback Registration Too Late",
			"Trying to set anti-cheat connected callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_clientConnectedCallback)
	{
		return false;
	}

	m_clientConnectedCallback = std::move(callback);
	return true;
}

bool CAntiCheatServer::RegisterClientDisconnectedCallback(CigFunction<void(int)>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Disconnected Callback Registration Too Late",
			"Trying to set anti-cheat disconnected callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_clientDisconnectedCallback)
	{
		return false;
	}

	m_clientDisconnectedCallback = std::move(callback);
	return true;
}

bool CAntiCheatServer::RegisterReceivedClientMessageCallback(
	CigFunction<void(int, const eastl::basic_string_view<char>&)>&& callback)
{
	if (!callback)
	{
		return false;
	}

	if (m_initLocked != 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"AntiCheat Client Message Callback Registration Too Late",
			"Trying to set anti-cheat client callback too late");
		return false;
	}

	CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
	if (m_receivedClientMessageCallback)
	{
		return false;
	}

	m_receivedClientMessageCallback = std::move(callback);
	return true;
}

void CAntiCheatServer::OnClientConnected(std::shared_ptr<CNetChannel> pClientChannel, const eastl::basic_string_view<char>& userId)
{
	if (pClientChannel == nullptr)
	{
		return;
	}

	const int accountId = pClientChannel->GetAccountID();
	if (accountId == 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"OnClientConnected",
			"Unexpected invalid account id");
		return;
	}

	_InterlockedCompareExchange8(reinterpret_cast<volatile signed char*>(&m_initLocked), 1, 0);
	CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);

	{
		CryAutoWriteLock<CIGRWLock> lock(
			m_connectedClientsLock,
			"void __cdecl CAntiCheatServer::OnClientConnected(class std::shared_ptr<class CNetChannel>,const class eastl::basic_string_view<char> &)",
			true,
			"m_connectedClientsLock");

		const std::pair<std::unordered_map<int, std::weak_ptr<CNetChannel>>::iterator, bool> insertResult =
			m_connectedClientsAccountIdToChannel.try_emplace(accountId, pClientChannel);
		if (!insertResult.second)
		{
			CIG_TRACE_WARNING(
				{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
				"OnClientConnected",
				"AccountId '$$' already exist in m_connectedClientsAccountIdToChannel",
				cig_trace::details::SField_int<cigTraceFldDef_AccountId>(accountId));
			return;
		}
	}

	if (m_clientConnectedCallback)
	{
		eastl::vector<cig::RSIBadge> rsiBadges;
		if (pClientChannel->m_params.m_additionalInfo.has_value())
		{
			const std::vector<int16_t>& sourceBadges = pClientChannel->m_params.m_additionalInfo->m_rsiBadges;
			rsiBadges.reserve(sourceBadges.size());
			for (int16_t badge : sourceBadges)
			{
				rsiBadges.push_back(static_cast<cig::RSIBadge>(badge));
			}
		}

		m_clientConnectedCallback(accountId, userId, rsiBadges);
	}
}

void CAntiCheatServer::OnClientDisconnected(std::shared_ptr<CNetChannel> pClientChannel)
{
	if (pClientChannel == nullptr)
	{
		return;
	}

	CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);
	const int accountId = pClientChannel->GetAccountID();
	if (accountId == 0)
	{
		CIG_TRACE_WARNING(
			{ ETraceTag::Team_Network, ETraceTag::Network, ETraceTag::Gateway },
			"OnClientDisconnected",
			"Unexpected invalid account id");
		return;
	}

	bool erasedClient = false;
	{
		CryAutoWriteLock<CIGRWLock> lock(
			m_connectedClientsLock,
			"void __cdecl CAntiCheatServer::OnClientDisconnected(class std::shared_ptr<class CNetChannel>)",
			true,
			"m_connectedClientsLock");

		const std::unordered_map<int, std::weak_ptr<CNetChannel>>::const_iterator it =
			m_connectedClientsAccountIdToChannel.find(accountId);
		if (it != m_connectedClientsAccountIdToChannel.cend())
		{
			m_connectedClientsAccountIdToChannel.erase(it);
			erasedClient = true;
		}
	}

	if (erasedClient && m_clientDisconnectedCallback)
	{
		m_clientDisconnectedCallback(accountId);
	}
}

void CAntiCheatServer::OnReceivedClientMessage(std::shared_ptr<CNetChannel> pClientChannel, const eastl::basic_string_view<char>& message) const
{
	CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);
	if (m_receivedClientMessageCallback && pClientChannel != nullptr)
	{
		m_receivedClientMessageCallback(pClientChannel->GetAccountID(), message);
	}
}

std::shared_ptr<CNetChannel> CAntiCheatServer::GetClientChannelFromAccountId(int accountId) const
{
	CryAutoReadLock<CIGRWLock> lock(
		m_connectedClientsLock,
		"class std::shared_ptr<class CNetChannel> __cdecl CAntiCheatServer::GetClientChannelFromAccountId(int) const",
		true,
		"m_connectedClientsLock");

	const std::unordered_map<int, std::weak_ptr<CNetChannel>>::const_iterator it =
		m_connectedClientsAccountIdToChannel.find(accountId);
	if (it != m_connectedClientsAccountIdToChannel.cend())
	{
		return it->second.lock();
	}

	return nullptr;
}

bool CAntiCheatServer::SendMessageToClient(int accountId, const eastl::basic_string_view<char>& message)
{
	if (message.empty())
	{
		CRY_ASSERT_MESSAGE(false, "Empty message");
		return false;
	}

	if (message.length() > 512)
	{
		CRY_ASSERT_MESSAGE(false, "Message too long");
		return false;
	}

	const std::shared_ptr<CNetChannel> pClientChannel = GetClientChannelFromAccountId(accountId);
	if (pClientChannel != nullptr && pClientChannel->m_status.load() < CNetChannel::EChannelStatus::Disconnecting)
	{
		pClientChannel->SendAntiCheatPacket(EPacketType::AntiCheatServer, message);
		return true;
	}

	return false;
}

bool CAntiCheatServer::KickClient(int accountId, SDisconnectionInfo&& disconnection)
{
	const std::shared_ptr<CNetChannel> pClientChannel = GetClientChannelFromAccountId(accountId);
	if (pClientChannel != nullptr && pClientChannel->m_status.load() < CNetChannel::EChannelStatus::Disconnecting)
	{
		pClientChannel->Disconnect(std::move(disconnection));
		return true;
	}

	return false;
}
