#pragma once

#include <CryString/CryString.h>
#include <EASTL/vector.h>
#include <cstdint>
#include <cstring>
#include <winsock2.h>
#include <ws2tcpip.h>

using TLocalNetAddress = uint16_t;

class alignas(4) CNetAddress
{
public:
	enum EType : uint8_t
	{
		eT_Null = 0,
		eT_Local = 1,
		eT_Socket = 2,
	};

	struct SNullAddr
	{
	};

	struct alignas(8) SSocketAddress
	{
		const sockaddr* m_pAddress = nullptr;
		int m_addressLength = 0;
	};

	CNetAddress()
	{
		m_which[0] = eT_Null;
	}

	explicit CNetAddress(TLocalNetAddress local)
	{
		m_which[0] = eT_Local;
		m_local = local;
	}

	explicit CNetAddress(const sockaddr* pSockAddr)
	{
		m_which[0] = eT_Null;
		if (!pSockAddr)
		{
			return;
		}
		if (pSockAddr->sa_family == AF_INET)
		{
			std::memcpy(&m_socketIp4, pSockAddr, sizeof(sockaddr_in));
			m_which[0] = eT_Socket;
		}
		else if (pSockAddr->sa_family == AF_INET6)
		{
			std::memcpy(&m_socketIp6, pSockAddr, sizeof(sockaddr_in6));
			m_which[0] = eT_Socket;
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Unsupported address family");
		}
	}

	explicit CNetAddress(const sockaddr_in& addr)
	{
		m_socketIp4 = addr;
		m_which[0] = eT_Socket;
	}

	explicit CNetAddress(const sockaddr_in6& addr)
	{
		m_socketIp6 = addr;
		m_which[0] = eT_Socket;
	}

	bool IsNull() const { return m_which[0] == eT_Null; }
	bool IsLocal() const { return m_which[0] == eT_Local; }
	bool IsSocket() const { return m_which[0] == eT_Socket; }
	bool IsPrivate() const;

	CryStringT<char> ToString() const;
	CryStringT<char> ToStringNoPort() const;
	uint16_t GetPort() const;
	void ChangePort(uint16_t port);
	SSocketAddress GetSocketAddress() const;

	bool operator<(const CNetAddress& other) const;
	bool operator==(const CNetAddress& other) const;
	bool operator!=(const CNetAddress& other) const { return !(*this == other); }

	union
	{
		SNullAddr m_null;
		TLocalNetAddress m_local;
		sockaddr m_socket;
		sockaddr_in m_socketIp4;
		sockaddr_in6 m_socketIp6;
	};
	uint8_t m_which[1]{};
};

using TNetAddressVec = eastl::vector<CNetAddress>;
