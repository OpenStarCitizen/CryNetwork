#pragma once

#include "Replication/ReplicationDefs.h"

class CReplicationModel;

class CMissionServiceClient
{
public:
	explicit CMissionServiceClient(CReplicationModel* pReplicationModel);
	~CMissionServiceClient();

	void OnPlayerAddedToReplicationLayer(EntityId playerId);
	void OnPlayerRemovedFromReplicationLayer(EntityId playerId);

private:
	CReplicationModel* m_pReplicationModel;
};
