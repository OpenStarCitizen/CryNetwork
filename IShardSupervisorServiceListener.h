#pragma once

#include <CryCore/Containers/CIGListenerSet.h>

struct SIncomingConnectionParams;
struct SNetworkNodeId;

struct IShardSupervisorServiceListener : public SCIGListener<IShardSupervisorServiceListener>
{
	~IShardSupervisorServiceListener() override = default;
	virtual void ExpectIncomingConnection(SIncomingConnectionParams&& incomingConnection) = 0;
	virtual void ConnectToReplicant(const SNetworkNodeId& remoteNodeId, const char* sessionGuid, const char* address) = 0;
};
