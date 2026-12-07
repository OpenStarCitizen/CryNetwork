#include "StdAfx.h"
#include "SocketIOManager.h"
#include "SocketResult.h"
#include "UDPDatagramSocket.h"
#include "../Network.h"
#include <CryCore/Memory/TempAllocator.h>
#include <algorithm>
#include <climits>
#include <cstdint>

SSocketIOManagerConfig::SSocketIOManagerConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_socket", "manager", "Socket Manager Configuration")
	, use_poll(this, "use_poll", true)
	, max_timeout(this, "max_timeout", 0.033f)
{
}

static StartupConfig::SAutoRegisterConfig<SSocketIOManagerConfig> g_AutoRegConfigSSocketIOManagerConfig;

static SOCKET CreateLoopbackSocket()
{
	const SOCKET s = socket(AF_INET, SOCK_DGRAM, IPPROTO_UDP);
	if (s == INVALID_SOCKET)
	{
		const int errorCode = WSAGetLastError();
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Create LoopBack Socket Error",
			"$$ returned socket error: $$ $$",
			cigTraceFld_text<cigTraceFldDef_Text>("socket"),
			cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
			cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		return INVALID_SOCKET;
	}

	sockaddr_in name{};
	name.sin_family = AF_INET;
	name.sin_addr.S_un.S_addr = htonl(INADDR_LOOPBACK);

	if (bind(s, reinterpret_cast<const sockaddr*>(&name), sizeof(name)) == SOCKET_ERROR)
	{
		const int errorCode = WSAGetLastError();
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Bind LoopBack Socket Error",
			"$$ returned socket error: $$ $$",
			cigTraceFld_text<cigTraceFldDef_Text>("bind"),
			cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
			cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		closesocket(s);
		return INVALID_SOCKET;
	}

	if (!MakeSocketNonBlocking(s))
	{
		const int errorCode = WSAGetLastError();
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"Make Loopback Socket Non-Blocking Error",
			"$$ returned socket error: $$ $$",
			cigTraceFld_text<cigTraceFldDef_Text>("MakeSocketNonBlocking"),
			cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
			cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		closesocket(s);
		return INVALID_SOCKET;
	}

	return s;
}

CSocketIOManager::CSocketIOManager()
	: m_config(&gEnv->pStartupConfig->GetConfig<SSocketIOManagerConfig>())
{
}

CSocketIOManager::~CSocketIOManager()
{
	if (m_wakeupSocket != INVALID_SOCKET)
	{
		closesocket(m_wakeupSocket);
	}
}

bool CSocketIOManager::Init()
{
	struct CAutoCloseSocket
	{
		explicit CAutoCloseSocket(SOCKET& s)
			: m_pSocket(&s)
		{
		}

		~CAutoCloseSocket()
		{
			if (m_pSocket != nullptr && *m_pSocket != INVALID_SOCKET)
			{
				closesocket(*m_pSocket);
				*m_pSocket = INVALID_SOCKET;
			}
		}

		void Release()
		{
			m_pSocket = nullptr;
		}

		SOCKET* m_pSocket = nullptr;
	};

	CRY_ASSERT(m_wakeupSocket == INVALID_SOCKET);
	m_wakeupSocket = CreateLoopbackSocket();
	if (m_wakeupSocket == INVALID_SOCKET)
	{
		return false;
	}
	CAutoCloseSocket closeWakeupSocket(m_wakeupSocket);

	CRY_ASSERT(m_wakeupSender == INVALID_SOCKET);
	m_wakeupSender = CreateLoopbackSocket();
	if (m_wakeupSender == INVALID_SOCKET)
	{
		return false;
	}
	CAutoCloseSocket closeWakeupSender(m_wakeupSender);

	int sockAddrSize = sizeof(m_wakeupAddr);
	if (getsockname(m_wakeupSocket, reinterpret_cast<sockaddr*>(&m_wakeupAddr), &sockAddrSize) == SOCKET_ERROR)
	{
		const int errorCode = WSAGetLastError();
		CIG_TRACE_LOG(
			eSeverity_Error,
			{ eTT_Network, eTT_Config, eTT_Crash, eTT_Perf },
			"SocketManagerInitError",
			"$$ returned socket error: $$ $$",
			cigTraceFld_text<cigTraceFldDef_Text>("getsockname"),
			cig_trace::details::SField_long<cigTraceFldDef_ErrorCode>(errorCode),
			cigTraceFld_text<cigTraceFldDef_Error>(SocketResultToString(errorCode)));
		return false;
	}

	CRY_ASSERT(sockAddrSize == sizeof(m_wakeupAddr));
	closeWakeupSender.Release();
	closeWakeupSocket.Release();
	return true;
}

bool CSocketIOManager::PollWait(CTimeValue asyncDeadline)
{
	CryAutoLock<CIGCriticalSection> lock(m_socketsLock, "bool __cdecl CSocketIOManager::PollWait(class CTimeValue)", true);
	if (m_config->use_poll.Get())
	{
		return Poll(asyncDeadline);
	}
	return Select(asyncDeadline);
}

bool CSocketIOManager::Select(CTimeValue asyncDeadline)
{
	SOCKET maxFd = m_wakeupSocket;
	fd_set readfds;
	fd_set writefds;
	FD_ZERO(&writefds);
	FD_ZERO(&readfds);
	FD_SET(m_wakeupSocket, &readfds);

	for (IRecvFromTarget* pTarget : m_sockets)
	{
		const SOCKET sock = pTarget->GetSocket();
		if (sock != INVALID_SOCKET)
		{
			FD_SET(sock, &readfds);
			if (pTarget->GetWaitWritable())
			{
				FD_SET(sock, &writefds);
			}
			maxFd = std::max(maxFd, sock);
		}
	}

	CTimeValue waitDuration = asyncDeadline - gEnv->pTimer->GetAsyncTime();
	if (waitDuration.GetValue() >= 0)
	{
		const CTimeValue maxTimeout(static_cast<double>(m_config->max_timeout.Get()));
		if (maxTimeout.GetValue() >= 0 && maxTimeout < waitDuration)
		{
			waitDuration = maxTimeout;
		}
	}
	else
	{
		waitDuration.SetValue(0);
	}

	int selectResult = 0;
	{
		CIG_PROFILE_SECTION(PROFILE_NETWORK, "select()");
		timeval timeout{};
		timeout.tv_sec = static_cast<long>(waitDuration.GetValue() / 10000000LL);
		timeout.tv_usec = static_cast<long>(1000000LL * (waitDuration.GetValue() % 10000000LL) / 10000000LL);
		selectResult = select(static_cast<int>(maxFd + 1), &readfds, &writefds, nullptr, &timeout);
		const float delayMs = static_cast<float>((gEnv->pTimer->GetAsyncTime() - asyncDeadline).GetSecondsAsDouble() * 1000.0);
		if (delayMs > 0.0f)
		{
			CIG_PROFILE_TAG_FLOAT("TimeoutDelay (ms): ", delayMs);
		}
	}

	if (selectResult <= 0)
	{
		return false;
	}

	CIG_PROFILE_SECTION(PROFILE_NETWORK, "Queue Socket Reads");
	if (FD_ISSET(m_wakeupSocket, &readfds))
	{
		QueueReadWakeUpSocket();
		--selectResult;
		if (selectResult <= 0)
		{
			return false;
		}
	}

	for (IRecvFromTarget* pTarget : m_sockets)
	{
		const SOCKET sock = pTarget->GetSocket();
		if (sock != INVALID_SOCKET)
		{
			if (FD_ISSET(sock, &writefds))
			{
				pTarget->ClearWaitWritable();
			}
			if (FD_ISSET(sock, &readfds))
			{
				pTarget->QueueRecvJob();
			}
		}
	}

	return selectResult > 0;
}

bool CSocketIOManager::Poll(CTimeValue asyncDeadline)
{
	TempAllocator<WSAPOLLFD> tempAlloc;
	std::vector<WSAPOLLFD, TempAllocator<WSAPOLLFD>> pollArray(tempAlloc);
	pollArray.reserve(m_sockets.size() + 1);

	for (IRecvFromTarget* pTarget : m_sockets)
	{
		const SOCKET sock = pTarget->GetSocket();
		if (sock != INVALID_SOCKET)
		{
			WSAPOLLFD entry{};
			entry.fd = sock;
			entry.events = pTarget->GetWaitWritable() ? (POLLIN | POLLOUT) : POLLIN;
			pollArray.push_back(entry);
		}
	}

	WSAPOLLFD wakeupEntry{};
	wakeupEntry.fd = m_wakeupSocket;
	wakeupEntry.events = POLLIN;
	pollArray.push_back(wakeupEntry);

	CTimeValue waitDuration = asyncDeadline - gEnv->pTimer->GetAsyncTime();
	if (waitDuration.GetValue() >= 0)
	{
		const CTimeValue maxTimeout(static_cast<double>(m_config->max_timeout.Get()));
		if (maxTimeout.GetValue() >= 0 && maxTimeout < waitDuration)
		{
			waitDuration = maxTimeout;
		}
	}
	else
	{
		waitDuration.SetValue(0);
	}

	int pollResult = 0;
	{
		CIG_PROFILE_SECTION(PROFILE_NETWORK, "poll()");
		const INT timeoutMs = static_cast<INT>(waitDuration.GetMilliSecondsAsInt64());
		pollResult = WSAPoll(pollArray.data(), static_cast<ULONG>(pollArray.size()), timeoutMs);
		const float delayMs = static_cast<float>((gEnv->pTimer->GetAsyncTime() - asyncDeadline).GetSecondsAsDouble() * 1000.0);
		if (delayMs > 0.0f)
		{
			CIG_PROFILE_TAG_FLOAT("TimeoutDelay (ms): ", delayMs);
		}
	}

	if (pollResult <= 0)
	{
		return false;
	}

	CIG_PROFILE_SECTION(PROFILE_NETWORK, "Queue Socket Reads");
	if (pollArray.back().revents != 0)
	{
		CRY_ASSERT(pollArray.back().fd == m_wakeupSocket);
		pollArray.pop_back();
		QueueReadWakeUpSocket();
		--pollResult;
		if (pollResult <= 0)
		{
			return false;
		}
	}

	size_t pollIdx = 0;
	for (IRecvFromTarget* pTarget : m_sockets)
	{
		const SOCKET sock = pTarget->GetSocket();
		if (sock != INVALID_SOCKET)
		{
			const WSAPOLLFD& pollFd = pollArray.at(pollIdx);
			CRY_ASSERT(pollFd.fd == sock);
			if ((pollFd.revents & POLLIN) != 0)
			{
				pTarget->QueueRecvJob();
			}
			if ((pollFd.revents & POLLOUT) != 0)
			{
				pTarget->ClearWaitWritable();
			}
			++pollIdx;
		}
	}

	return pollResult > 0;
}

void CSocketIOManager::WakeUp()
{
	if (m_wakeupSender == INVALID_SOCKET)
	{
		return;
	}

	const CTimeValue wakeupRequestedTime = gEnv->pTimer->GetAsyncTime();
	const int r = sendto(
		m_wakeupSender,
		reinterpret_cast<const char*>(&wakeupRequestedTime),
		sizeof(wakeupRequestedTime),
		0,
		reinterpret_cast<const sockaddr*>(&m_wakeupAddr),
		sizeof(m_wakeupAddr));

	if (r == SOCKET_ERROR)
	{
		const int err = WSAGetLastError();
		if (err != WSAEWOULDBLOCK && err != WSAEINPROGRESS)
		{
			CryFatalError("Wakeup socket sendto error %d", err);
		}
	}
	else
	{
		CRY_ASSERT(r == sizeof(wakeupRequestedTime));
	}
}

void CSocketIOManager::QueueReadWakeUpSocket()
{
	CNetwork::Get()->GetScheduler().QueueJob(
		CNetScheduler::ESchedulerPhase::ReadSockets,
		[this]()
		{
			CIG_PROFILE_SECTION(PROFILE_NETWORK, "CSocketIOManager::ReadWakeUpSocket");
			int wakeupCount = 0;
			CTimeValue earliestWakeup(LLONG_MAX);
			CTimeValue wakeupRequestedTime(0);

			while (true)
			{
				const int r = recvfrom(
					m_wakeupSocket,
					reinterpret_cast<char*>(&wakeupRequestedTime),
					sizeof(wakeupRequestedTime),
					0,
					nullptr,
					nullptr);
				if (r == SOCKET_ERROR)
				{
					const int err = WSAGetLastError();
					if (err == WSAEWOULDBLOCK || err == 0)
					{
						break;
					}
					CRY_ASSERT(r == sizeof(wakeupRequestedTime));
				}
				else if (r != sizeof(wakeupRequestedTime))
				{
					CRY_ASSERT(r == sizeof(wakeupRequestedTime));
				}

				++wakeupCount;
				if (wakeupRequestedTime < earliestWakeup)
				{
					earliestWakeup = wakeupRequestedTime;
				}
			}

			if (wakeupCount != 0)
			{
				CIG_PROFILE_TAG_INT("Wakeups: ", wakeupCount);
				const float delayMs = static_cast<float>((gEnv->pTimer->GetAsyncTime() - earliestWakeup).GetSecondsAsDouble() * 1000.0);
				if (delayMs > 0.0f)
				{
					CIG_PROFILE_TAG_FLOAT("Wake delay (ms): ", delayMs);
				}
			}
		});
}
