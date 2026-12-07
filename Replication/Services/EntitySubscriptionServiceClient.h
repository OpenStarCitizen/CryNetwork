#pragma once

#include "Replication/ReplicationDefs.h"

#include <CigServices/ICIGPushSystem.h>
#include <CryThreading/CigCriticalSection.h>
#include "Metrics/IMetrics.h"

#include <memory>
#include <queue>

class CReplicatedEntity;
class CReplicationModel;

class CEntitySubscriptionServiceClient
{
public:
	struct BindingQueueElement
	{
		EntityId m_entityId;
		EntityId m_playerId;
		bool m_bind;
	};

	explicit CEntitySubscriptionServiceClient(CReplicationModel* pReplicationModel);
	~CEntitySubscriptionServiceClient();

	void Update();
	void OnPlayerAddedToReplicationLayer(EntityId playerId);
	void OnPlayerRemovedFromReplicationLayer(CigPODWeakPtr<const CReplicatedEntity> pPlayer);
	void OnClientReadyToRequestESSBindings(EntityId playerId);
	void NotifyIndependentlyStreamableEntityRegistered(EntityId entityId);

private:
	CReplicationModel* m_pReplicationModel;
	std::queue<BindingQueueElement> m_pendingBindQueue;
	CIGCriticalSection m_pendingBindQueueCS;
	SScopedSubscription<unsigned int, ICIGPushSystemSubscriptions, 4294967295> m_shardPushSubscription;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::IGauge>> m_pEssBind;
	std::shared_ptr<Metrics::IVariableMetric<Metrics::ICounter>> m_pEssBindFailure;
	int m_nbActiveBinds;
};
