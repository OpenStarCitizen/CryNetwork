#include "StdAfx.h"
#include "NetAddress.h"

CryStringT<char> CNetAddress::ToString() const
{
	switch (m_which[0])
	{
	case eT_Null:
		return "<null>";
	case eT_Local:
	{
		CryStringT<char> result;
		result.Format("%s:%u", "<local>", m_local);
		return result;
	}
	case eT_Socket:
		if (m_socket.sa_family == AF_INET)
		{
			char ipBuf[22]{};
			if (inet_ntop(AF_INET, &m_socketIp4.sin_addr, ipBuf, sizeof(ipBuf)) != nullptr)
			{
				CryStringT<char> result;
				result.Format("%s:%u", ipBuf, ntohs(m_socketIp4.sin_port));
				return result;
			}
		}
		else if (m_socket.sa_family == AF_INET6)
		{
			char ipBuf[80]{};
			if (inet_ntop(AF_INET6, &m_socketIp6.sin6_addr, ipBuf, 65) != nullptr)
			{
				CryStringT<char> result;
				result.Format("[%s]:%u", ipBuf, ntohs(m_socketIp6.sin6_port));
				return result;
			}
		}
		return "<unconvertable socket address>";
	default:
		return "<unknown address type>";
	}
}

CryStringT<char> CNetAddress::ToStringNoPort() const
{
	if (m_which[0] == eT_Null)
	{
		return "<null>";
	}
	if (m_which[0] == eT_Local)
	{
		CryStringT<char> result;
		result.Format("%s", "<local>");
		return result;
	}
	if (m_which[0] != eT_Socket)
	{
		return "<unknown address type>";
	}

	if (m_socket.sa_family == AF_INET)
	{
		char ipBuf[22]{};
		if (inet_ntop(AF_INET, &m_socketIp4.sin_addr, ipBuf, sizeof(ipBuf)) != nullptr)
		{
			CryStringT<char> result;
			result.Format("%s", ipBuf);
			return result;
		}
		return "<unconvertable socket address>";
	}

	if (m_socket.sa_family == AF_INET6)
	{
		char ipBuf[80]{};
		if (inet_ntop(AF_INET6, &m_socketIp6.sin6_addr, ipBuf, 65) != nullptr)
		{
			CryStringT<char> result;
			result.Format("[%s]", ipBuf);
			return result;
		}
	}

	return "<unconvertable socket address>";
}

uint16_t CNetAddress::GetPort() const
{
	if (m_which[0] == eT_Null)
	{
		CRY_ASSERT_MESSAGE(false, "Invalid to call GetPort() on a null address");
		return 0;
	}
	if (m_which[0] == eT_Local)
	{
		return m_local;
	}
	if (m_which[0] == eT_Socket)
	{
		if (m_socket.sa_family == AF_INET || m_socket.sa_family == AF_INET6)
		{
			return ntohs(m_socketIp4.sin_port);
		}
		CRY_ASSERT_MESSAGE(false, "Unsupported address family");
		return 0;
	}

	CRY_ASSERT_MESSAGE(false, "Unknown address type");
	return 0;
}

void CNetAddress::ChangePort(uint16_t port)
{
	if (m_which[0] == eT_Null)
	{
		CRY_ASSERT_MESSAGE(false, "Invalid to call ChangePort() on a null address");
		return;
	}
	if (m_which[0] == eT_Local)
	{
		m_local = port;
		return;
	}
	if (m_which[0] == eT_Socket)
	{
		if (m_socket.sa_family == AF_INET || m_socket.sa_family == AF_INET6)
		{
			m_socketIp4.sin_port = htons(port);
		}
		else
		{
			CRY_ASSERT_MESSAGE(false, "Unsupported address family");
		}
		return;
	}

	CRY_ASSERT_MESSAGE(false, "Unknown address type");
}

CNetAddress::SSocketAddress CNetAddress::GetSocketAddress() const
{
	if (m_which[0] == eT_Socket)
	{
		if (m_socket.sa_family == AF_INET)
		{
			return { &m_socket, static_cast<int>(sizeof(sockaddr_in)) };
		}
		if (m_socket.sa_family == AF_INET6)
		{
			return { &m_socket, static_cast<int>(sizeof(sockaddr_in6)) };
		}
		CRY_ASSERT_MESSAGE(false, "Unsupported address family");
	}
	else
	{
		CRY_ASSERT_MESSAGE(false, "Not a socket address");
	}
	return {};
}

bool CNetAddress::IsPrivate() const
{
	if (m_which[0] != eT_Socket)
	{
		return m_which[0] == eT_Local;
	}

	if (m_socket.sa_family == AF_INET)
	{
		const uint32_t addr = ntohl(m_socketIp4.sin_addr.S_un.S_addr);
		return (addr >= 0x0A000000u && addr <= 0x0AFFFFFFu)
			|| (addr >= 0xAC100000u && addr <= 0xAC1FFFFFu)
			|| (addr >= 0xC0A80000u && addr <= 0xC0A8FFFFu)
			|| (addr >= 0x7F000000u && addr <= 0x7FFFFFFFu)
			|| (addr >= 0xA9FE0000u && addr <= 0xA9FEFFFFu)
			|| ((addr & 0xF0000000u) == 0xE0000000u)
			|| (addr >= 0xC0000200u && addr <= 0xC00002FFu)
			|| (addr >= 0xC6336400u && addr <= 0xC63364FFu)
			|| (addr >= 0xCB007100u && addr <= 0xCB0071FFu);
	}

	if (m_socket.sa_family == AF_INET6)
	{
		const uint8_t* bytes = m_socketIp6.sin6_addr.u.Byte;
		const bool isLinkLocal = bytes[0] == 0xFE && (bytes[1] & 0xC0) == 0x80;
		const bool isUniqueLocal = (bytes[0] & 0xFE) == 0xFC;
		const bool isDocumentation = bytes[0] == 0x20 && bytes[1] == 0x01 && bytes[2] == 0x0D && bytes[3] == 0xB8;
		in6_addr loopback{};
		loopback.u.Byte[15] = 1;
		const bool isLoopback = std::memcmp(&m_socketIp6.sin6_addr, &loopback, sizeof(in6_addr)) == 0;
		return isLinkLocal || isUniqueLocal || isDocumentation || isLoopback;
	}

	CRY_ASSERT_MESSAGE(false, "Unsupported address family");
	return false;
}

bool CNetAddress::operator<(const CNetAddress& other) const
{
	if (m_which[0] != other.m_which[0])
	{
		return m_which[0] < other.m_which[0];
	}
	if (m_which[0] == eT_Null)
	{
		return false;
	}
	if (m_which[0] == eT_Local)
	{
		return m_local < other.m_local;
	}
	if (m_which[0] != eT_Socket)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown address type");
		return false;
	}

	if (m_socket.sa_family != other.m_socket.sa_family)
	{
		return m_socket.sa_family < other.m_socket.sa_family;
	}
	if (m_socket.sa_family == AF_INET)
	{
		return std::memcmp(&m_socketIp4, &other.m_socketIp4, sizeof(sockaddr_in)) < 0;
	}
	if (m_socket.sa_family == AF_INET6)
	{
		return std::memcmp(&m_socketIp6, &other.m_socketIp6, sizeof(sockaddr_in6)) < 0;
	}

	CRY_ASSERT_MESSAGE(false, "Unsupported address family");
	return false;
}

bool CNetAddress::operator==(const CNetAddress& other) const
{
	if (m_which[0] != other.m_which[0])
	{
		return false;
	}
	if (m_which[0] == eT_Null)
	{
		return true;
	}
	if (m_which[0] == eT_Local)
	{
		return m_local == other.m_local;
	}
	if (m_which[0] != eT_Socket)
	{
		CRY_ASSERT_MESSAGE(false, "Unknown address type");
		return false;
	}

	if (m_socket.sa_family != other.m_socket.sa_family)
	{
		return false;
	}
	if (m_socket.sa_family == AF_INET)
	{
		return std::memcmp(&m_socketIp4, &other.m_socketIp4, sizeof(sockaddr_in)) == 0;
	}
	if (m_socket.sa_family == AF_INET6)
	{
		return std::memcmp(&m_socketIp6, &other.m_socketIp6, sizeof(sockaddr_in6)) == 0;
	}

	CRY_ASSERT_MESSAGE(false, "Unsupported address family");
	return false;
}
