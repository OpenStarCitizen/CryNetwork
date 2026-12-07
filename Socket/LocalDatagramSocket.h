#pragma once

#include "DatagramDispatcher.h"
#include "NetAddress.h"
#include <CryString/CryString.h>
#include <CryThreading/CryThread.h>
#include <cstdint>
#include <map>
#include <vector>

class CLocalDatagramSocket final : public CDatagramDispatcher
{
public:
	static IDatagramSocketPtr FindOrCreate(TLocalNetAddress addr);

	~CLocalDatagramSocket() override
	{
		s_manager.Unregister(this);
	}

	uint16_t GetBoundPort() const override;
	CNetAddress GetBoundAddress() const override;
	CryStackStringT<char, 512> GetBoundAddressString() const override;
	ESocketResult Send(const CPacket& packet, const CNetAddress& to) override;

private:
	enum : TLocalNetAddress
	{
		MAX_FREE_ADDRESSES = 16,
	};

	class CManager
	{
	public:
		CManager();

		IDatagramSocketPtr FindOrCreate(TLocalNetAddress addr);
		IDatagramSocketPtr GetSocket(TLocalNetAddress addr);
		void Unregister(CLocalDatagramSocket* pSocket);

	private:
		CIGCriticalSection m_lock;
		std::vector<TLocalNetAddress> m_freeAddresses;
		std::map<TLocalNetAddress, CLocalDatagramSocket*> m_sockets;
	};

	explicit CLocalDatagramSocket(TLocalNetAddress bindAddr)
		: m_bindAddr(bindAddr)
		, m_bindAddrString(CNetAddress(bindAddr).ToString())
	{
	}

	static CManager s_manager;

	TLocalNetAddress m_bindAddr = 0;
	CryStringT<char> m_bindAddrString;
};
