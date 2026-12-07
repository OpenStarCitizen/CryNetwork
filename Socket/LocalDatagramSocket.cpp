#include "StdAfx.h"
#include "LocalDatagramSocket.h"
#include "../Gateway/Packet.h"
#include "../Network.h"
#include <memory>

CLocalDatagramSocket::CManager CLocalDatagramSocket::s_manager;

IDatagramSocketPtr CLocalDatagramSocket::FindOrCreate(TLocalNetAddress addr)
{
	return s_manager.FindOrCreate(addr);
}

uint16_t CLocalDatagramSocket::GetBoundPort() const
{
	return m_bindAddr;
}

CNetAddress CLocalDatagramSocket::GetBoundAddress() const
{
	return CNetAddress(m_bindAddr);
}

CryStackStringT<char, 512> CLocalDatagramSocket::GetBoundAddressString() const
{
	return CryStackStringT<char, 512>(m_bindAddrString);
}

ESocketResult CLocalDatagramSocket::Send(const CPacket& packet, const CNetAddress& to)
{
	if (!to.IsLocal())
	{
		return ESocketResult::Success;
	}

	const IDatagramSocketPtr pTarget = s_manager.GetSocket(to.GetPort());
	if (pTarget != nullptr)
	{
		const CPacket::SSendBufferInfo sendInfo = packet.GetSendInfo();
		std::unique_ptr<CPacket> pCopy = std::make_unique<CPacket>(packet);
		pCopy->m_stream.ResetReadPos();
		if (pCopy->InitAfterRecv(static_cast<int>(sendInfo.m_numBytes)))
		{
			std::weak_ptr<IDatagramSocket> pWeakTarget = pTarget->weak_from_this();
			std::shared_ptr<CPacket> pSharedPacket(std::move(pCopy));
			const TLocalNetAddress srcAddr = m_bindAddr;

			CNetwork::Get()->GetIntQueue().Push(
				[pWeakTarget, srcAddr, pSharedPacket]()
				{
					const IDatagramSocketPtr pLockedTarget = pWeakTarget.lock();
					if (pLockedTarget != nullptr)
					{
						std::unique_ptr<CPacket> pDelivered = std::make_unique<CPacket>(*pSharedPacket);
						pLockedTarget->OnPacket(gEnv->pTimer->GetAsyncTime(), *pLockedTarget, CNetAddress(srcAddr), std::move(pDelivered));
					}
				});
		}
	}
	else
	{
		std::weak_ptr<IDatagramSocket> pWeakSelf = weak_from_this();
		const CNetAddress dstAddr = to;
		CNetwork::Get()->GetIntQueue().Push(
			[pWeakSelf, dstAddr]()
			{
				const IDatagramSocketPtr pLockedSelf = pWeakSelf.lock();
				if (pLockedSelf != nullptr)
				{
					pLockedSelf->OnSocketRecvError(
						*pLockedSelf,
						dstAddr,
						SDisconnectionInfo(30011, "%s", "The destination CLocalDatagramSocket is missing"));
				}
			});
	}

	return ESocketResult::Success;
}

CLocalDatagramSocket::CManager::CManager()
{
	m_freeAddresses.reserve(MAX_FREE_ADDRESSES);
	for (TLocalNetAddress i = 1; i <= MAX_FREE_ADDRESSES; ++i)
	{
		m_freeAddresses.push_back(i);
	}
	CRY_ASSERT(m_freeAddresses.size() == MAX_FREE_ADDRESSES);
}

IDatagramSocketPtr CLocalDatagramSocket::CManager::FindOrCreate(TLocalNetAddress addr)
{
	CryAutoLock<CIGCriticalSection> lock(m_lock, "class std::shared_ptr<struct IDatagramSocket> __cdecl CLocalDatagramSocket::CManager::FindOrCreate(unsigned short)", true);

	if (addr == 0)
	{
		while (!m_freeAddresses.empty())
		{
			const TLocalNetAddress candidate = m_freeAddresses.back();
			m_freeAddresses.pop_back();
			if (m_sockets.find(candidate) == m_sockets.end())
			{
				addr = candidate;
				break;
			}
		}

		if (addr == 0)
		{
			CIG_TRACE_LOG(
				eSeverity_Critical,
				{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
				"AddressAllocation",
				"No free local net addresses");
			return nullptr;
		}
	}

	const std::map<TLocalNetAddress, CLocalDatagramSocket*>::const_iterator it = m_sockets.find(addr);
	if (it != m_sockets.end())
	{
		return it->second->shared_from_this();
	}

	std::shared_ptr<CLocalDatagramSocket> pNewSocket(new CLocalDatagramSocket(addr));
	m_sockets[addr] = pNewSocket.get();
	return pNewSocket;
}

IDatagramSocketPtr CLocalDatagramSocket::CManager::GetSocket(TLocalNetAddress addr)
{
	CryAutoLock<CIGCriticalSection> lock(m_lock, "class std::shared_ptr<struct IDatagramSocket> __cdecl CLocalDatagramSocket::CManager::GetSocket(unsigned short)", true);
	const std::map<TLocalNetAddress, CLocalDatagramSocket*>::const_iterator it = m_sockets.find(addr);
	if (it != m_sockets.end())
	{
		return it->second->shared_from_this();
	}
	return nullptr;
}

void CLocalDatagramSocket::CManager::Unregister(CLocalDatagramSocket* pSocket)
{
	if (pSocket == nullptr || pSocket->m_bindAddr == 0)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> lock(m_lock, "void __cdecl CLocalDatagramSocket::CManager::Unregister(class CLocalDatagramSocket *)", true);
	const std::map<TLocalNetAddress, CLocalDatagramSocket*>::iterator it = m_sockets.find(pSocket->m_bindAddr);
	if (it != m_sockets.end() && it->second == pSocket)
	{
		m_sockets.erase(it);
		if (pSocket->m_bindAddr <= MAX_FREE_ADDRESSES)
		{
			m_freeAddresses.push_back(pSocket->m_bindAddr);
		}
	}
}
