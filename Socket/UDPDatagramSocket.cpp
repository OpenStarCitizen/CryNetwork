#include "StdAfx.h"
#include "UDPDatagramSocket.h"
#include "InternetSimulatorSocket.h"
#include "SocketResult.h"
#include "../Gateway/Packet.h"
#include "../NetCVars.h"
#include "../Network.h"
#include <algorithm>
#include <cstring>

CUDPDatagramSocket::CManager CUDPDatagramSocket::s_manager;

SSocketUDPConfig::SSocketUDPConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_socket", "udp", "UDP Socket Configuration")
	, send_buffer_min(this, "send_buffer_min", 0x100000)
	, send_buffer_max(this, "send_buffer_max", 0x7FFFFFFF)
	, send_buffer_growth_factor(this, "send_buffer_growth_factor", 2.0f)
	, send_would_block_retries(this, "send_would_block_retries", 1)
	, recv_buffer_min(this, "recv_buffer_min", 0x100000)
	, recv_buffer_max(this, "recv_buffer_max", 0x7FFFFFFF)
	, recv_buffer_growth_factor(this, "recv_buffer_growth_factor", 2.0f)
	, recv_buffer_max_fullness(this, "recv_buffer_max_fullness", 0.75f)
	, recv_burst_packets_max(this, "recv_burst_packets_max", 256)
	, recv_burst_log_interval(this, "recv_burst_log_interval", 30.0f)
{
}

static StartupConfig::SAutoRegisterConfig<SSocketUDPConfig> g_AutoRegConfigSSocketUDPConfig;

bool MakeSocketNonBlocking(SOCKET socket)
{
	u_long argp = 1;
	if (ioctlsocket(socket, FIONBIO, &argp) != SOCKET_ERROR)
	{
		return true;
	}

	const int errorCode = WSAGetLastError();
	CIG_TRACE_LOG(
		eSeverity_Warning,
		{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
		"NonBlockingSocketError",
		"$$ returned socket error: $$ $$",
		cigTraceFld_text<cigTraceFldDef_Text>("ioctlsocket"),
		cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
		cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
	return false;
}

IDatagramSocketPtr CUDPDatagramSocket::FindOrCreate(const CNetAddress& addr, uint32_t flags)
{
	IDatagramSocketPtr pExisting = CInternetSimulatorSocket::Find(addr, flags);
	if (pExisting != nullptr)
	{
		return pExisting;
	}

	CUDPDatagramSocketPtr pUdpSocket = s_manager.FindOrCreate(addr, flags);
	if (pUdpSocket == nullptr)
	{
		return nullptr;
	}

	return std::make_shared<CInternetSimulatorSocket>(std::move(pUdpSocket));
}

IDatagramSocketPtr CUDPDatagramSocket::FindOrCreatePortScan(const CNetAddress& baseAddr, uint16_t maxPorts, int16_t portStep, uint32_t flags)
{
	uint16_t port = baseAddr.GetPort();
	if (port == 0)
	{
		return nullptr;
	}

	CNetAddress candidateAddr = baseAddr;
	IDatagramSocketPtr pSocket;
	for (uint16_t attempt = 0; attempt < maxPorts; ++attempt)
	{
		candidateAddr.ChangePort(port);
		pSocket = CInternetSimulatorSocket::Find(candidateAddr, flags);
		if (pSocket == nullptr)
		{
			CUDPDatagramSocketPtr pUdpSocket = s_manager.FindOrCreate(candidateAddr, flags);
			if (pUdpSocket != nullptr)
			{
				pSocket = std::make_shared<CInternetSimulatorSocket>(std::move(pUdpSocket));
			}
		}

		port = static_cast<uint16_t>(port + portStep);
		if (pSocket != nullptr)
		{
			break;
		}
	}

	return pSocket;
}

CUDPDatagramSocket::CUDPDatagramSocket(const CNetAddress& addr, uint32_t flags)
	: m_config(&gEnv->pStartupConfig->GetConfig<SSocketUDPConfig>())
{
	m_socket.m_recvBufferSize = static_cast<uint32_t>(m_config->recv_buffer_min.Get());
	m_socket.m_sendBufferSize = static_cast<uint32_t>(m_config->send_buffer_min.Get());
	m_socket.m_bindAddr = addr;
	m_socket.m_bindAddrString = addr.ToString();
	m_flags = flags;
}

CUDPDatagramSocket::~CUDPDatagramSocket()
{
	s_manager.Unregister(this);
	CNetwork::Get()->GetSocketManager().UnregisterSocket(this);
	CloseSocket();
}

bool CUDPDatagramSocket::ReInit(SOCKET oldSocket, uint32_t oldRegenCounter)
{
	CryAutoWriteLock<CIGRWLock> lock(m_socket.m_lock, "bool __cdecl CUDPDatagramSocket::ReInit(unsigned __int64,unsigned int)", true, "m_socket.m_lock");

	if (m_socket.m_fd != INVALID_SOCKET && (oldSocket != m_socket.m_fd || oldRegenCounter != m_socket.m_regenCounter))
	{
		return true;
	}

	CloseSocket();

	if ((m_atomicFlags.fetch_and(~WAIT_WRITABLE) & WAIT_WRITABLE) != 0)
	{
		ClearWaitWritable();
	}

	const CNetAddress::SSocketAddress bindSockAddr = m_socket.m_bindAddr.GetSocketAddress();
	if (bindSockAddr.m_pAddress == nullptr)
	{
		CIG_TRACE_LOG(
			eSeverity_Warning,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Bind Address Invalid",
			"Could not bind UDP socket to address $$",
			cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddr.ToString().c_str()));
		return false;
	}

	m_socket.m_fd = socket(bindSockAddr.m_pAddress->sa_family, SOCK_DGRAM, IPPROTO_UDP);
	if (m_socket.m_fd == INVALID_SOCKET)
	{
		return ReportError("socket");
	}

	if (!MakeSocketNonBlocking(m_socket.m_fd))
	{
		CloseSocket();
		return false;
	}

	const int actualSendBuffer = GetBufferSizeUncached(true);
	if (actualSendBuffer != static_cast<int>(m_socket.m_sendBufferSize))
	{
		const uint32_t targetSendBuffer = m_socket.m_sendBufferSize;
		m_socket.m_sendBufferSize = static_cast<uint32_t>(actualSendBuffer);
		SetBufferSize(true, targetSendBuffer);
	}

	const int actualRecvBuffer = GetBufferSizeUncached(false);
	if (actualRecvBuffer != static_cast<int>(m_socket.m_recvBufferSize))
	{
		const uint32_t targetRecvBuffer = m_socket.m_recvBufferSize;
		m_socket.m_recvBufferSize = static_cast<uint32_t>(actualRecvBuffer);
		SetBufferSize(false, targetRecvBuffer);
	}

	const int reuseAddr = (m_flags & eSF_ReuseAddr) != 0 ? 1 : 0;
	if (setsockopt(m_socket.m_fd, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&reuseAddr), sizeof(reuseAddr)) != 0)
	{
		ReportError("SetSockOpt(SO_REUSEADDR)");
		CloseSocket();
		return false;
	}

	const int exclusiveAddr = (m_flags & eSF_ExclusiveAddr) != 0 ? 1 : 0;
	if (setsockopt(m_socket.m_fd, SOL_SOCKET, SO_EXCLUSIVEADDRUSE, reinterpret_cast<const char*>(&exclusiveAddr), sizeof(exclusiveAddr)) != 0)
	{
		ReportError("SetSockOpt(SO_EXCLUSIVEADDRUSE)");
		CloseSocket();
		return false;
	}

	if (bindSockAddr.m_pAddress->sa_family == AF_INET6)
	{
		const int v6Only = 0;
		setsockopt(m_socket.m_fd, IPPROTO_IPV6, IPV6_V6ONLY, reinterpret_cast<const char*>(&v6Only), sizeof(v6Only));
	}

	if (bind(m_socket.m_fd, bindSockAddr.m_pAddress, bindSockAddr.m_addressLength) != 0)
	{
		const int errorCode = WSAGetLastError();
		if (errorCode == WSAEACCES || errorCode == WSAEADDRINUSE)
		{
			CIG_TRACE_LOG(
				eSeverity_Notice,
				{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
				"Socket Bind Port Unusable",
				"Bind to $$ failed because port is already in use or reserved by OS. Socket error: $$ $$",
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
				cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		}
		else
		{
			CIG_TRACE_LOG(
				eSeverity_Warning,
				{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
				"Socket Bind Failed",
				"Bind to $$ returned socket error: $$ $$",
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
				cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		}
		CloseSocket();
		return false;
	}

	if (m_socket.m_bindAddr.GetPort() == 0)
	{
		sockaddr_storage boundStorage{};
		int sockAddrLen = sizeof(boundStorage);
		if (getsockname(m_socket.m_fd, reinterpret_cast<sockaddr*>(&boundStorage), &sockAddrLen) != 0)
		{
			ReportError("getsockname");
			CloseSocket();
			return false;
		}
		m_socket.m_bindAddr = CNetAddress(reinterpret_cast<const sockaddr*>(&boundStorage));
		CRY_ASSERT(m_socket.m_bindAddr.GetSocketAddress().m_pAddress != nullptr);
		m_socket.m_bindAddrString = m_socket.m_bindAddr.ToString();
	}

	CIG_TRACE_LOG(
		eSeverity_Notice,
		{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
		"Socket Init",
		"Initialized UDP socket [$$] bound to [$$] send buffer [$$] recv buffer [$$]",
		cig_trace::details::SField_int<cigTraceFldDef_Int>(static_cast<int>(m_socket.m_fd)),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(GetBufferSize(true)),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(GetBufferSize(false)));

	++m_socket.m_regenCounter;
	return true;
}

void CUDPDatagramSocket::CloseSocket()
{
	CryAutoWriteLock<CIGRWLock> lock(m_socket.m_lock, "void __cdecl CUDPDatagramSocket::CloseSocket(void)", true, "m_socket.m_lock");
	if (m_socket.m_fd != INVALID_SOCKET)
	{
		closesocket(m_socket.m_fd);
		m_socket.m_fd = INVALID_SOCKET;
	}
}

bool CUDPDatagramSocket::ReportError(const char* functionThatErrored)
{
	const int errorCode = WSAGetLastError();
	CIG_TRACE_LOG(
		eSeverity_Error,
		{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
		"ReportSocketError",
		"$$ socket[$$] address[$$] error: $$ $$",
		cigTraceFld_text<cigTraceFldDef_Text>(functionThatErrored),
		cig_trace::details::SField_int<cigTraceFldDef_Int>(static_cast<int>(m_socket.m_fd)),
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
		cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
		cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
	return false;
}

int CUDPDatagramSocket::GetBufferSizeUncached(bool isSend) const
{
	int bufferSize = -1;
	int length = sizeof(bufferSize);
	const int optName = isSend ? SO_SNDBUF : SO_RCVBUF;
	if (getsockopt(m_socket.m_fd, SOL_SOCKET, optName, reinterpret_cast<char*>(&bufferSize), &length) == SOCKET_ERROR)
	{
		const int errorCode = WSAGetLastError();
		CIG_TRACE_LOG(
			eSeverity_Warning,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"GetBufferSize GetSockOpt Error",
			"On socket of address $$ getsockopt($$, SOL_SOCKET, $$, $$, $$) resulted in error: $$ $$",
			cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
			cig_trace::details::SField_int<cigTraceFldDef_Int>(static_cast<int>(m_socket.m_fd)),
			cig_trace::details::SField_int<cigTraceFldDef_Int>(optName),
			cig_trace::details::SField_int<cigTraceFldDef_Int>(bufferSize),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(length),
			cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
			cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		return -1;
	}

	CRY_ASSERT(sizeof(bufferSize) == length);
	return bufferSize;
}

bool CUDPDatagramSocket::SetBufferSizeUncached(bool isSend, uint32_t requestedBufferSize)
{
	CRY_ASSERT(m_socket.m_lock.IsHoldingWriteLock());

	const uint32_t maxBufferSize = static_cast<uint32_t>(isSend ? m_config->send_buffer_max.Get() : m_config->recv_buffer_max.Get());
	uint32_t clampedSize = std::min(requestedBufferSize, maxBufferSize);
	const int optName = isSend ? SO_SNDBUF : SO_RCVBUF;
	if (setsockopt(m_socket.m_fd, SOL_SOCKET, optName, reinterpret_cast<const char*>(&clampedSize), sizeof(clampedSize)) != SOCKET_ERROR)
	{
		return true;
	}

	const int errorCode = WSAGetLastError();
	CIG_TRACE_LOG(
		eSeverity_Warning,
		{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
		"SetBufferSize SetSockOpt Error",
		"On socket of address $$ setsockopt($$, SOL_SOCKET, $$, $$, $$) resulted in error: $$ $$",
		cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
		cig_trace::details::SField_int<cigTraceFldDef_Int>(static_cast<int>(m_socket.m_fd)),
		cig_trace::details::SField_int<cigTraceFldDef_Int>(optName),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(clampedSize),
		cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(sizeof(clampedSize)),
		cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
		cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
	return false;
}

uint32_t CUDPDatagramSocket::GetBufferSize(bool isSend)
{
	uint32_t cachedSize = 0;
	{
		CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "unsigned int __cdecl CUDPDatagramSocket::GetBufferSize(bool)", true, "m_socket.m_lock");
		cachedSize = isSend ? m_socket.m_sendBufferSize : m_socket.m_recvBufferSize;
	}

	if (cachedSize == 0)
	{
		CryAutoWriteLock<CIGRWLock> lock(m_socket.m_lock, "unsigned int __cdecl CUDPDatagramSocket::GetBufferSize(bool)", true, "m_socket.m_lock");
		const int uncached = GetBufferSizeUncached(isSend);
		if (isSend)
		{
			m_socket.m_sendBufferSize = static_cast<uint32_t>(uncached);
		}
		else
		{
			m_socket.m_recvBufferSize = static_cast<uint32_t>(uncached);
		}
		cachedSize = static_cast<uint32_t>(uncached);
	}

	return cachedSize;
}

bool CUDPDatagramSocket::SetBufferSize(bool isSend, uint32_t requestedBufferSize)
{
	uint32_t originalSize = 0;
	int resultSize = 0;
	{
		CryAutoWriteLock<CIGRWLock> lock(m_socket.m_lock, "bool __cdecl CUDPDatagramSocket::SetBufferSize(bool,unsigned int)", true, "m_socket.m_lock");
		uint32_t& cachedRef = isSend ? m_socket.m_sendBufferSize : m_socket.m_recvBufferSize;
		if (requestedBufferSize == cachedRef || !SetBufferSizeUncached(isSend, requestedBufferSize))
		{
			return false;
		}
		originalSize = cachedRef;
		resultSize = GetBufferSizeUncached(isSend);
		if (resultSize >= 0)
		{
			cachedRef = static_cast<uint32_t>(resultSize);
		}
	}

	if (static_cast<uint32_t>(resultSize) == originalSize)
	{
		return false;
	}

	if (static_cast<int>(resultSize) > static_cast<int>(originalSize) && static_cast<uint32_t>(resultSize) < requestedBufferSize)
	{
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Socket Buffer Size (OS Limited)",
			"BindAddress[$$] isSend[$$] original[$$] requested[$$] result[$$]",
			cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
			cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>("SendBuffer", isSend),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Original", originalSize),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Requested", requestedBufferSize),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Result", static_cast<uint32_t>(resultSize)));
	}
	else
	{
		CIG_TRACE_LOG(
			eSeverity_Notice,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Socket Buffer Size",
			"BindAddress[$$] isSend[$$] original[$$] requested[$$] result[$$]",
			cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
			cig_trace::details::SField_boolean<cigTraceFldDef_Boolean>("SendBuffer", isSend),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Original", originalSize),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Requested", requestedBufferSize),
			cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("Result", static_cast<uint32_t>(resultSize)));
	}

	return true;
}

uint16_t CUDPDatagramSocket::GetBoundPort() const
{
	return m_socket.m_bindAddr.GetPort();
}

CNetAddress CUDPDatagramSocket::GetBoundAddress() const
{
	CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "class CNetAddress __cdecl CUDPDatagramSocket::GetBoundAddress(void) const", true, "m_socket.m_lock");
	return m_socket.m_bindAddr;
}

CryStackStringT<char, 512> CUDPDatagramSocket::GetBoundAddressString() const
{
	CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "class CryStackStringT<char,512> __cdecl CUDPDatagramSocket::GetBoundAddressString(void) const", true, "m_socket.m_lock");
	return CryStackStringT<char, 512>(m_socket.m_bindAddrString);
}

ESocketResult CUDPDatagramSocket::Send(const CPacket& packet, const CNetAddress& to)
{
	const CNetAddress::SSocketAddress destAddr = to.GetSocketAddress();
	const CPacket::SSendBufferInfo packetInfo = packet.GetSendInfo();
	if (packetInfo.m_pBuffer == nullptr || packetInfo.m_numBytes == 0)
	{
		return ESocketResult::Success;
	}

	int retriesRemaining = m_config->send_would_block_retries.Get();
	while (true)
	{
		SOCKET sockFd = INVALID_SOCKET;
		uint32_t regenCounter = 0;
		{
			CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "enum ESocketResult __cdecl CUDPDatagramSocket::Send(const class CPacket &,const class CNetAddress &)", true, "m_socket.m_lock");
			sockFd = m_socket.m_fd;
			regenCounter = m_socket.m_regenCounter;
		}

		int errorCode = CNetCVars::Get().net_dbg_forceSocketSendFail;
		if (errorCode == 0)
		{
			const int sendToResult = sendto(
				sockFd,
				reinterpret_cast<const char*>(packetInfo.m_pBuffer),
				static_cast<int>(packetInfo.m_numBytes),
				0,
				destAddr.m_pAddress,
				destAddr.m_addressLength);
			if (sendToResult != SOCKET_ERROR)
			{
				CRY_ASSERT(sendToResult == static_cast<int>(packetInfo.m_numBytes));
				return ESocketResult::Success;
			}
			errorCode = WSAGetLastError();
		}

		if (errorCode == WSAEWOULDBLOCK)
		{
			const double growthFactor = static_cast<double>(m_config->send_buffer_growth_factor.Get());
			const uint32_t maxSendBuf = static_cast<uint32_t>(m_config->send_buffer_max.Get());
			const uint32_t curSendBuf = GetBufferSize(true);
			const uint32_t requestedBuf = static_cast<uint32_t>(std::min(static_cast<double>(maxSendBuf), static_cast<double>(curSendBuf) * growthFactor));
			if (SetBufferSize(true, requestedBuf))
			{
				if (retriesRemaining > 0)
				{
					--retriesRemaining;
					continue;
				}
			}
			m_atomicFlags.fetch_or(WAIT_WRITABLE);
		}
		else if (errorCode == WSAENOBUFS)
		{
			if (retriesRemaining > 0)
			{
				--retriesRemaining;
				continue;
			}
			m_atomicFlags.fetch_or(WAIT_WRITABLE);
		}
		else if (errorCode == WSA_INVALID_HANDLE || errorCode == ERROR_NETNAME_DELETED || errorCode == WSAEBADF
			|| errorCode == WSAEFAULT || errorCode == WSAEINVAL || errorCode == WSAENOTSOCK
			|| errorCode == WSAENETDOWN || errorCode == WSAENETUNREACH || errorCode == WSAENETRESET
			|| errorCode == WSAESHUTDOWN)
		{
			{
				CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "enum ESocketResult __cdecl CUDPDatagramSocket::Send(const class CPacket &,const class CNetAddress &)", true, "m_socket.m_lock");
				CIG_TRACE_LOG(
					eSeverity_Notice,
					{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
					"Socket Send Error (ReInit)",
					"UDP send of $$ bytes to $$ from socket bound to $$ failed because of socket error: $$ $$",
					cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(packetInfo.m_numBytes),
					cigTraceFld_text<cigTraceFldDef_SocketAddress>(to.ToString().c_str()),
					cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
					cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
					cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
			}
			ReInit(sockFd, regenCounter);
			return static_cast<ESocketResult>(errorCode);
		}
		else if (errorCode == WSAEMSGSIZE)
		{
			CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "enum ESocketResult __cdecl CUDPDatagramSocket::Send(const class CPacket &,const class CNetAddress &)", true, "m_socket.m_lock");
			CIG_TRACE_LOG(
				eSeverity_Warning,
				{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
				"Socket Send Error (Failure)",
				"UDP send of $$ bytes to $$ from socket bound to $$ failed because of socket error: $$ $$",
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(packetInfo.m_numBytes),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(to.ToString().c_str()),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
				cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
			return static_cast<ESocketResult>(errorCode);
		}

		{
			CryAutoReadLock<CIGRWLock> lock(m_socket.m_lock, "enum ESocketResult __cdecl CUDPDatagramSocket::Send(const class CPacket &,const class CNetAddress &)", true, "m_socket.m_lock");
			CIG_TRACE_LOG(
				eSeverity_Notice,
				{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
				"Socket Send Error (Ignore)",
				"UDP send of $$ bytes to $$ from socket bound to $$ failed because of socket error: $$ $$",
				cig_trace::details::SField_ulong<cigTraceFldDef_UInt>(packetInfo.m_numBytes),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(to.ToString().c_str()),
				cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
				cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
				cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		}
		return static_cast<ESocketResult>(errorCode);
	}
}

SOCKET CUDPDatagramSocket::GetSocket() const
{
	return m_socket.m_fd;
}

bool CUDPDatagramSocket::GetWaitWritable() const
{
	return (m_atomicFlags.load() & WAIT_WRITABLE) != 0;
}

void CUDPDatagramSocket::ClearWaitWritable()
{
	if ((m_atomicFlags.fetch_and(~WAIT_WRITABLE) & WAIT_WRITABLE) != 0)
	{
		if ((m_atomicFlags.fetch_or(QUEUED_WRITABLE) & QUEUED_WRITABLE) == 0)
		{
			std::weak_ptr<IDatagramSocket> pWeakSelf = weak_from_this();
			CNetwork::Get()->GetScheduler().QueueJob(
				CNetScheduler::ESchedulerPhase::ReadSockets,
				[pWeakSelf]()
				{
					const IDatagramSocketPtr pLocked = pWeakSelf.lock();
					if (pLocked != nullptr)
					{
						CUDPDatagramSocket* pThis = static_cast<CUDPDatagramSocket*>(pLocked.get());
						pThis->m_atomicFlags.fetch_and(~QUEUED_WRITABLE);
						pThis->OnWritable(*pThis);
					}
				});
		}
	}
}

void CUDPDatagramSocket::QueueRecvJob()
{
	if ((m_atomicFlags.fetch_or(QUEUED_RECV) & QUEUED_RECV) == 0)
	{
		std::weak_ptr<IDatagramSocket> pWeakSelf = weak_from_this();
		CNetwork::Get()->GetScheduler().QueueJob(
			CNetScheduler::ESchedulerPhase::ReadSockets,
			[pWeakSelf]()
			{
				const IDatagramSocketPtr pLocked = pWeakSelf.lock();
				if (pLocked != nullptr)
				{
					CUDPDatagramSocket* pThis = static_cast<CUDPDatagramSocket*>(pLocked.get());
					pThis->m_atomicFlags.fetch_and(~QUEUED_RECV);
					pThis->Recv();
				}
			});
	}
}

void CUDPDatagramSocket::Recv()
{
	const uint32_t maxBurstPackets = static_cast<uint32_t>(m_config->recv_burst_packets_max.Get());
	uint32_t totalBytesRead = 0;
	uint32_t numPacketsRead = 0;

	while (true)
	{
		{
			CryAutoLock<CIGCriticalSection> recvLock(m_recv.m_lock, "void __cdecl CUDPDatagramSocket::Recv(void)", true);
			if (m_recv.m_pPacket == nullptr)
			{
				m_recv.m_pPacket = std::make_unique<CPacket>();
			}
			else
			{
				m_recv.m_pPacket->ResetForRecv();
			}

			SOCKET sockFd = INVALID_SOCKET;
			uint32_t regenCounter = 0;
			{
				CryAutoReadLock<CIGRWLock> sockLock(m_socket.m_lock, "void __cdecl CUDPDatagramSocket::Recv(void)", true, "m_socket.m_lock");
				sockFd = m_socket.m_fd;
				regenCounter = m_socket.m_regenCounter;
			}

			sockaddr_storage rawFrom{};
			int rawFromLen = sizeof(rawFrom);
			const CPacket::SRecvBufferInfo recvInfo = m_recv.m_pPacket->GetRecvInfo();
			int recvResult = recvfrom(
				sockFd,
				reinterpret_cast<char*>(recvInfo.m_pBuffer),
				static_cast<int>(recvInfo.m_numBytes),
				0,
				reinterpret_cast<sockaddr*>(&rawFrom),
				&rawFromLen);

			int errorCode = 0;
			if (recvResult == SOCKET_ERROR)
			{
				errorCode = WSAGetLastError();
			}
			else
			{
				const int forcedFail = CNetCVars::Get().net_dbg_forceSocketRecvFail;
				if (forcedFail != 0)
				{
					recvResult = SOCKET_ERROR;
					errorCode = forcedFail;
				}
			}

			if (rawFromLen <= 0)
			{
				CRY_ASSERT_MESSAGE(false, "Unable to get source address");
				break;
			}

			const CNetAddress from(reinterpret_cast<const sockaddr*>(&rawFrom));
			if (!from.IsSocket())
			{
				CRY_ASSERT_MESSAGE(false, "Source address is of an unexpected type");
				break;
			}

			if (recvResult == SOCKET_ERROR)
			{
				if (errorCode == 0 || errorCode == WSAEWOULDBLOCK)
				{
					break;
				}

				if (errorCode == WSAECONNRESET)
				{
					OnSocketRecvError(*this, from, SDisconnectionInfo(30011, "Connection reset %d(%s)", errorCode, SocketResultToString(errorCode)));
					break;
				}

				if (errorCode == WSAEMSGSIZE)
				{
					OnSocketRecvError(*this, from, SDisconnectionInfo(30003, "Message size %d(%s)", errorCode, SocketResultToString(errorCode)));
					break;
				}

				if (errorCode == WSA_INVALID_HANDLE || errorCode == ERROR_NETNAME_DELETED || errorCode == WSA_OPERATION_ABORTED
					|| errorCode == WSAEBADF || errorCode == WSAEFAULT || errorCode == WSAEINVAL
					|| errorCode == WSAENOTSOCK || errorCode == WSAENETDOWN || errorCode == WSAENETUNREACH
					|| errorCode == WSAENETRESET || errorCode == WSAESHUTDOWN || errorCode == WSAEHOSTDOWN
					|| errorCode == WSAEHOSTUNREACH)
				{
					{
						CryAutoReadLock<CIGRWLock> sockLock(m_socket.m_lock, "void __cdecl CUDPDatagramSocket::Recv(void)", true, "m_socket.m_lock");
						CIG_TRACE_LOG(
							eSeverity_Notice,
							{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
							"Socket Recv Error (ReInit)",
							"UDP recv from $$ on socket bound to $$ failed because of socket error: $$ $$",
							cigTraceFld_text<cigTraceFldDef_SocketAddress>(from.ToString().c_str()),
							cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
							cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
							cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
					}
					ReInit(sockFd, regenCounter);
					break;
				}

				STraceAutoScope traceScope;
				{
					CryAutoReadLock<CIGRWLock> sockLock(m_socket.m_lock, "void __cdecl CUDPDatagramSocket::Recv(void)", true, "m_socket.m_lock");
					CIG_TRACE_LOG(
						eSeverity_Notice,
						{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
						"Socket Recv Error (Disconnect)",
						"UDP recv from $$ on socket bound to $$ failed because of socket error: $$ $$",
						cigTraceFld_text<cigTraceFldDef_SocketAddress>(from.ToString().c_str()),
						cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
						cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
						cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
				}
				OnSocketRecvError(*this, from, SDisconnectionInfo(30002, "Socket error on recv %d(%s)", errorCode, SocketResultToString(errorCode)));
				break;
			}

			totalBytesRead += static_cast<uint32_t>(recvResult);
			if (m_recv.m_pPacket->InitAfterRecv(recvResult))
			{
				const CTimeValue asyncRecvTime = gEnv->pTimer->GetAsyncTime();
				OnPacket(asyncRecvTime, *this, from, std::move(m_recv.m_pPacket));
			}
		}

		if (maxBurstPackets != 0)
		{
			++numPacketsRead;
			if (numPacketsRead >= maxBurstPackets)
			{
				break;
			}
		}
	}

	const double growthFactor = static_cast<double>(m_config->recv_buffer_growth_factor.Get());
	if (growthFactor > 1.0)
	{
		const uint32_t currentBufSize = GetBufferSize(false);
		const double threshold = static_cast<double>(currentBufSize) * static_cast<double>(m_config->recv_buffer_max_fullness.Get());
		if (static_cast<double>(totalBytesRead) >= threshold)
		{
			const uint32_t maxRecvBuf = static_cast<uint32_t>(m_config->recv_buffer_max.Get());
			const uint32_t newSize = static_cast<uint32_t>(std::min(static_cast<double>(maxRecvBuf), static_cast<double>(currentBufSize) * growthFactor));
			SetBufferSize(false, newSize);
		}
	}

	if (maxBurstPackets != 0 && numPacketsRead >= maxBurstPackets)
	{
		const uint32_t bursts = ++m_bursts.m_numBursts;
		if (bursts != 0)
		{
			const CTimeValue oldLogTime = m_bursts.m_lastBurstLogTime;
			const CTimeValue now = gEnv->pTimer->GetAsyncTime();
			const float elapsedSeconds = static_cast<float>((now - oldLogTime).GetSecondsAsDouble());
			if (elapsedSeconds >= m_config->recv_burst_log_interval.Get())
			{
				if (InterlockedCompareExchange64(
						reinterpret_cast<volatile int64_t*>(&m_bursts.m_lastBurstLogTime),
						now.GetValue(),
						oldLogTime.GetValue()) == oldLogTime.GetValue())
				{
					m_bursts.m_numBursts.fetch_sub(bursts);
					CryAutoReadLock<CIGRWLock> sockLock(m_socket.m_lock, "void __cdecl CUDPDatagramSocket::Recv(void)", true, "m_socket.m_lock");
					CIG_TRACE_LOG(
						eSeverity_Error,
						{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
						"Socket Recv Burst Limit",
						"UDP recvs on socket bound to $$ were limited at reading $$ packets $$ times in last $$ seconds",
						cigTraceFld_text<cigTraceFldDef_SocketAddress>(m_socket.m_bindAddrString.c_str()),
						cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("burstLimit", maxBurstPackets),
						cig_trace::details::SField_ulong<cigTraceFldDef_UInt>("numBursts", bursts),
						cig_trace::details::SField_float<cigTraceFldDef_Seconds>(elapsedSeconds));
				}
			}
		}
	}
}

CUDPDatagramSocketPtr CUDPDatagramSocket::CManager::FindOrCreate(const CNetAddress& addr, uint32_t flags)
{
	CryAutoLock<CIGCriticalSection> lock(m_lock, "class std::shared_ptr<class CUDPDatagramSocket> __cdecl CUDPDatagramSocket::CManager::FindOrCreate(const class CNetAddress &,unsigned int)", true);

	const std::map<CNetAddress, CUDPDatagramSocket*>::const_iterator it = m_sockets.find(addr);
	if (it != m_sockets.end())
	{
		return std::static_pointer_cast<CUDPDatagramSocket>(it->second->shared_from_this());
	}

	CUDPDatagramSocketPtr pSocket(new CUDPDatagramSocket(addr, flags));
	if (!pSocket->ReInit(INVALID_SOCKET, 0))
	{
		return nullptr;
	}

	CNetwork::Get()->GetSocketManager().RegisterSocket(pSocket.get());
	m_sockets[pSocket->m_socket.m_bindAddr] = pSocket.get();
	return pSocket;
}

void CUDPDatagramSocket::CManager::Unregister(CUDPDatagramSocket* pSocket)
{
	if (pSocket == nullptr)
	{
		return;
	}

	CryAutoLock<CIGCriticalSection> lock(m_lock, "void __cdecl CUDPDatagramSocket::CManager::Unregister(class CUDPDatagramSocket *)", true);
	const std::map<CNetAddress, CUDPDatagramSocket*>::iterator it = m_sockets.find(pSocket->m_socket.m_bindAddr);
	if (it != m_sockets.end() && it->second == pSocket)
	{
		m_sockets.erase(it);
	}
}
