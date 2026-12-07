#pragma once

#include <cstdint>
#include <memory>
#include <unordered_map>
#include <utility>
#include <EASTL/string_view.h>
#include <EASTL/vector.h>

#include "CigAssert.h"
#include "CigFunction.h"
#include "CryString/CryString.h"
#include "Multithreading/CigConcurrentAccessCheck.h"
#include "Multithreading/CigRWLock.h"

class CNetChannel;
struct SDisconnectionInfo;

namespace cig
{
	enum class RSIBadge : int16_t;
}

enum EDisconnectionCauseAntiCheat : int32_t
{
	eDCAC_Invalid = 0x11170,
	eDCAC_InternalError = 0x11171,
	eDCAC_InvalidMessage = 0x11172,
	eDCAC_AuthenticationFailed = 0x11173,
	eDCAC_NullClient = 0x11174,
	eDCAC_HeartbeatTimeout = 0x11175,
	eDCAC_ClientViolation = 0x11176,
	eDCAC_BackendViolation = 0x11177,
	eDCAC_TemporaryCooldown = 0x11178,
	eDCAC_TemporaryBanned = 0x11179,
	eDCAC_PermanentBanned = 0x1117A,
};

struct IAntiCheatClient
{
	virtual ~IAntiCheatClient() = default;
	virtual bool SetUserId(const eastl::basic_string_view<char>& userId) = 0;
	virtual bool RegisterConnectedToServerCallback(CigFunction<void()>&& callback) = 0;
	virtual bool RegisterDisconnectedFromServerCallback(CigFunction<void()>&& callback) = 0;
	virtual bool RegisterReceivedServerMessageCallback(CigFunction<void(const eastl::basic_string_view<char>&)>&& callback) = 0;
	virtual bool SendMessageToServer(const eastl::basic_string_view<char>& message) = 0;
};

struct IAntiCheatServer
{
	virtual ~IAntiCheatServer() = default;
	virtual bool RegisterClientConnectedCallback(
		CigFunction<void(int, const eastl::basic_string_view<char>&, const eastl::vector<cig::RSIBadge>&)>&& callback) = 0;
	virtual bool RegisterClientDisconnectedCallback(CigFunction<void(int)>&& callback) = 0;
	virtual bool RegisterReceivedClientMessageCallback(
		CigFunction<void(int, const eastl::basic_string_view<char>&)>&& callback) = 0;
	virtual bool SendMessageToClient(int accountId, const eastl::basic_string_view<char>& message) = 0;
	virtual bool KickClient(int accountId, SDisconnectionInfo&& disconnection) = 0;
};

class CAntiCheatClient final : public IAntiCheatClient
{
public:
	CAntiCheatClient() = default;
	~CAntiCheatClient() override = default;

	bool SetUserId(const eastl::basic_string_view<char>& userId) override;
	bool RegisterConnectedToServerCallback(CigFunction<void()>&& callback) override;
	bool RegisterDisconnectedFromServerCallback(CigFunction<void()>&& callback) override;
	bool RegisterReceivedServerMessageCallback(CigFunction<void(const eastl::basic_string_view<char>&)>&& callback) override;
	bool SendMessageToServer(const eastl::basic_string_view<char>& message) override;

	eastl::basic_string_view<char> GetUserId() const;

	void MarkInitialized()
	{
		_InterlockedCompareExchange8(reinterpret_cast<volatile signed char*>(&m_initLocked), 1, 0);
	}

	void OnConnectedToServer(std::shared_ptr<CNetChannel> pChannel)
	{
		{
			CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
			if (!m_pChannel.expired())
			{
				return;
			}
			m_pChannel = std::move(pChannel);
		}

		if (m_connectedToServerCallback)
		{
			m_connectedToServerCallback();
		}
	}

	void OnDisconnectedFromServer()
	{
		bool wasConnected = false;
		{
			CAutoSharedWriteAccessCheck accessCheck(m_accessCheck, false);
			if (!m_pChannel.expired())
			{
				m_pChannel.reset();
				wasConnected = true;
			}
		}

		if (wasConnected && m_disconnectedFromServerCallback)
		{
			m_disconnectedFromServerCallback();
		}
	}

	void OnReceivedServerMessage(const eastl::basic_string_view<char>& message) const
	{
		if (m_pChannel.expired())
		{
			CRY_ASSERT_MESSAGE(false, "No channel");
			return;
		}

		if (!message.empty())
		{
			CAutoSharedReadAccessCheck accessCheck(m_accessCheck, false);
			if (m_receivedServerMessageCallback)
			{
				m_receivedServerMessageCallback(message);
			}
		}
	}

private:
	mutable CIGSharedAccessCheck m_accessCheck;
	CryStringT<char> m_localUserId;
	std::weak_ptr<CNetChannel> m_pChannel;
	CigFunction<void()> m_connectedToServerCallback;
	CigFunction<void()> m_disconnectedFromServerCallback;
	CigFunction<void(const eastl::basic_string_view<char>&)> m_receivedServerMessageCallback;
	uint8_t m_initLocked = 0;
};

class CAntiCheatServer final : public IAntiCheatServer
{
public:
	CAntiCheatServer() = default;
	~CAntiCheatServer() override = default;

	bool RegisterClientConnectedCallback(
		CigFunction<void(int, const eastl::basic_string_view<char>&, const eastl::vector<cig::RSIBadge>&)>&& callback) override;
	bool RegisterClientDisconnectedCallback(CigFunction<void(int)>&& callback) override;
	bool RegisterReceivedClientMessageCallback(
		CigFunction<void(int, const eastl::basic_string_view<char>&)>&& callback) override;
	bool SendMessageToClient(int accountId, const eastl::basic_string_view<char>& message) override;
	bool KickClient(int accountId, SDisconnectionInfo&& disconnection) override;

	void OnClientConnected(std::shared_ptr<CNetChannel> pClientChannel, const eastl::basic_string_view<char>& userId);
	void OnClientDisconnected(std::shared_ptr<CNetChannel> pClientChannel);
	void OnReceivedClientMessage(std::shared_ptr<CNetChannel> pClientChannel, const eastl::basic_string_view<char>& message) const;

private:
	std::shared_ptr<CNetChannel> GetClientChannelFromAccountId(int accountId) const;

	mutable CIGSharedAccessCheck m_accessCheck;
	CigFunction<void(int, const eastl::basic_string_view<char>&, const eastl::vector<cig::RSIBadge>&)> m_clientConnectedCallback;
	CigFunction<void(int)> m_clientDisconnectedCallback;
	CigFunction<void(int, const eastl::basic_string_view<char>&)> m_receivedClientMessageCallback;
	mutable CIGRWLock m_connectedClientsLock;
	std::unordered_map<int, std::weak_ptr<CNetChannel>> m_connectedClientsAccountIdToChannel;
	uint8_t m_initLocked = 0;
};
