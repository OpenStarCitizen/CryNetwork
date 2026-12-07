#pragma once

#include "IRecvFromTarget.h"
#include <CryCore/StartupConfig/StartupConfig.h>
#include <CrySystem/TimeValue.h>
#include <CryThreading/CryThread.h>
#include <algorithm>
#include <vector>
#include <winsock2.h>

struct SSocketIOManagerConfig : public StartupConfig::IConfig
{
private:
	explicit SSocketIOManagerConfig(StartupConfig::IConfigManager* pManager);
	friend struct StartupConfig::SAutoRegisterConfig<SSocketIOManagerConfig>;

public:
	StartupConfig::SValue<bool> use_poll;
	StartupConfig::SValue<float> max_timeout;
};

class CSocketIOManager
{
public:
	CSocketIOManager();
	~CSocketIOManager();

	bool Init();
	bool PollWait(CTimeValue asyncDeadline);
	void WakeUp();

	void RegisterSocket(IRecvFromTarget* pTarget)
	{
		if (pTarget != nullptr)
		{
			CryAutoLock<CIGCriticalSection> lock(m_socketsLock, "void __cdecl CSocketIOManager::RegisterSocket(struct IRecvFromTarget *)", true);
			if (std::find(m_sockets.begin(), m_sockets.end(), pTarget) == m_sockets.end())
			{
				m_sockets.push_back(pTarget);
			}
		}
	}

	void UnregisterSocket(IRecvFromTarget* pTarget)
	{
		CryAutoLock<CIGCriticalSection> lock(m_socketsLock, "void __cdecl CSocketIOManager::UnregisterSocket(struct IRecvFromTarget *)", true);
		std::vector<IRecvFromTarget*>::iterator it = std::find(m_sockets.begin(), m_sockets.end(), pTarget);
		if (it != m_sockets.end())
		{
			if (it != m_sockets.end() - 1)
			{
				*it = m_sockets.back();
			}
			m_sockets.pop_back();
		}
	}

private:
	bool Select(CTimeValue asyncDeadline);
	bool Poll(CTimeValue asyncDeadline);
	void QueueReadWakeUpSocket();

	const SSocketIOManagerConfig* m_config = nullptr;
	CIGCriticalSection m_socketsLock;
	std::vector<IRecvFromTarget*> m_sockets;
	sockaddr_in m_wakeupAddr{};
	SOCKET m_wakeupSocket = INVALID_SOCKET;
	SOCKET m_wakeupSender = INVALID_SOCKET;
};
