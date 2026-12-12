#include "StdAfx.h"
#include "ShardSupervisorClient.h"

#include <CryNetwork/IShardSupervisorService.h>
#include <CrySystem/ISystem.h>

#include <utility>

CShardSupervisorClient* CShardSupervisorClient::s_pThis = nullptr;

CShardSupervisorClient::CShardSupervisorClient()
{
	CRY_ASSERT(!s_pThis);
	s_pThis = this;

	if (gEnv->IsDedicated())
	{
		if (IShardSupervisorService* pShardSupervisorService = gEnv->pCIGServices->GetInternal()->GetShardSupervisorService())
		{
			pShardSupervisorService->RegisterListener(this, "CShardSupervisorClient");
		}
	}
}

CShardSupervisorClient::~CShardSupervisorClient()
{
	CRY_ASSERT(s_pThis == this);
	s_pThis = nullptr;
}

void CShardSupervisorClient::RegisterNetworkCallbacks(
	CigFixedSizeFunction<8, 0, void(const SIncomingConnectionParams&)>&& expectFunction,
	CigFixedSizeFunction<8, 0, void(const SOutgoingConnectionParams&)>&& connectFunction)
{
	m_expectFunction = std::move(expectFunction);
	m_connectFunction = std::move(connectFunction);

	if (m_expectFunction)
	{
		for (const SIncomingConnectionParams& incomingConnection : m_expectedConnections)
		{
			m_expectFunction(incomingConnection);
		}
		m_expectedConnections.clear();
	}
}

void CShardSupervisorClient::ExpectIncomingConnection(SIncomingConnectionParams&& incomingConnection)
{
	if (m_expectFunction)
	{
		m_expectFunction(incomingConnection);
	}
	else
	{
		m_expectedConnections.push_back(std::move(incomingConnection));
	}
}

void CShardSupervisorClient::ConnectToReplicant(const SNetworkNodeId& remoteNodeId, const char* sessionGuid, const char* address)
{
	CRY_ASSERT(gEnv->IsDedicated());

	if (m_connectFunction)
	{
		SOutgoingConnectionParams params;
		params.m_address = address;
		params.m_info.m_sessionGuid = sessionGuid;
		params.m_info.m_remoteNodeId = remoteNodeId;
		m_connectFunction(params);
	}
}
