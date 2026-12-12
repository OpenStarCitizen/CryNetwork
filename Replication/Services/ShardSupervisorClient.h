#pragma once

#include <CryNetwork/IShardSupervisorServiceListener.h>
#include "CigFixedSizeFunction.h"
#include "Gateway/NetNub.h"

#include <vector>

class CShardSupervisorClient final : public IShardSupervisorServiceListener
{
public:
	static CShardSupervisorClient* s_pThis;

	CShardSupervisorClient();
	~CShardSupervisorClient() override;

	void RegisterNetworkCallbacks(
		CigFixedSizeFunction<8, 0, void(const SIncomingConnectionParams&)>&& expectFunction,
		CigFixedSizeFunction<8, 0, void(const SOutgoingConnectionParams&)>&& connectFunction);

private:
	void ExpectIncomingConnection(SIncomingConnectionParams&& incomingConnection) override;
	void ConnectToReplicant(const SNetworkNodeId& remoteNodeId, const char* sessionGuid, const char* address) override;

	std::vector<SIncomingConnectionParams> m_expectedConnections;
	CigFixedSizeFunction<8, 0, void(const SIncomingConnectionParams&)> m_expectFunction;
	CigFixedSizeFunction<8, 0, void(const SOutgoingConnectionParams&)> m_connectFunction;
};
