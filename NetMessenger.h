#pragma once

#include <CryNetwork/INetMessenger.h>
#include <CryThreading/CigCriticalSection.h>
#include <atomic>
#include <cstdint>
#include <unordered_map>

class CNetwork;

class CNetMessenger : public INetMessenger
{
public:
	CNetMessenger() = default;
	~CNetMessenger() override = default;

	void EnableRegistration();
	void RouteMessage(const CSerializedBuffer& buffer, const SNetSenderInfo& fromInfo);

	std::unordered_map<uint32_t, INetMessenger::IHandlerBase*>* GetHandlerMap() override;
	void ReleaseHandlerMap() override;

protected:
	ENetSendResult SendMessage_Internal(uint32_t msgId, CSerializedBuffer&& buffer, const SNetworkNodeId& toNodeId) override;

private:
	friend class CNetwork;

	std::unordered_map<uint32_t, INetMessenger::IHandlerBase*> m_handlerMap;
	CIGCriticalSection m_mapLock;
	std::atomic<bool> m_bRegAllowed{ true };
	uint32_t m_messageMapHash = 0;
};
