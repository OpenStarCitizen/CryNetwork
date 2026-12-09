#include "StdAfx.h"
#include "EntitySubscriptionServiceClient.h"

#include "Replication/IReplicationModel.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicationModel.h"

#include <CigServices/ICIGServices.h>
#include <CigServices/IEntitySubscriptionService.h>
#include <CigServices/IShardGraphQueryApi.h>
#include <CigServices/ISocialService.h>
#include <CryCore/TempAllocator.h>
#include <CryEntitySystem/IEntitySnapshot.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Trace/CigTrace.h>
#include <grpcpp/support/status.h>

#include <map>
#include <string>
#include <utility>
#include <vector>

CEntitySubscriptionServiceClient::CEntitySubscriptionServiceClient(CReplicationModel* pReplicationModel)
	: m_pReplicationModel(pReplicationModel)
	, m_nbActiveBinds(0)
{
	IMetrics* pMetrics = gEnv->pCIGServices->GetMetrics();
	std::map<std::string, std::string> bindLabels{ { "type", "Bind" } };
	m_pEssBind = pMetrics->CreateGauge(Metrics::Domain::ess, static_cast<Metrics::Metric>(0), bindLabels, "Total number of bind maintained by the RL due to ESS");

	std::map<std::string, std::string> failureLabels{ { "type", "BindFailure" } };
	m_pEssBindFailure = pMetrics->CreateCounter(Metrics::Domain::ess, static_cast<Metrics::Metric>(0), failureLabels, "Total number of bind that failed due to entity not existing on the RL");
}

CEntitySubscriptionServiceClient::~CEntitySubscriptionServiceClient()
{
	m_pReplicationModel = nullptr;
}

void CEntitySubscriptionServiceClient::Update()
{
	static const cig::static_function_name fn(__FUNCSIG__);
	CryAutoLock<CIGCriticalSection> lock(m_pendingBindQueueCS, fn, true);

	std::vector<BindingQueueElement, TempAllocator<BindingQueueElement>> deferredBinds;
	while (!m_pendingBindQueue.empty())
	{
		const BindingQueueElement& element = m_pendingBindQueue.front();
		if (element.m_bind)
		{
			const IReplicationModel::EBindIndependentlyStreamableResult result =
				m_pReplicationModel->RecvBindIndependentlyStreamableEntityToPlayer(element.m_entityId, element.m_playerId);

			if (result == IReplicationModel::EBindIndependentlyStreamableResult::EntityOrphaned)
			{
				deferredBinds.push_back(element);
			}
			else if (result != IReplicationModel::EBindIndependentlyStreamableResult::Success)
			{
				if (m_pEssBindFailure != nullptr)
				{
					m_pEssBindFailure->Increment();
				}

				cigTrace(
					static_cast<ESeverity>(4),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
					"Binding update",
					"Failure to bind entityId $$ to playerId $$. Result: $$",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_EntityId>(element.m_entityId),
					cigTraceFld_entityId<cigTraceFldDef_PlayerId>(element.m_playerId),
					static_cast<int>(result));
			}
		}
		else
		{
			m_pReplicationModel->RecvUnbindIndependentlyStreamableEntityFromPlayer(element.m_entityId, element.m_playerId);
		}
		m_pendingBindQueue.pop();
	}

	for (const BindingQueueElement& deferred : deferredBinds)
	{
		m_pendingBindQueue.push(deferred);
	}

	if (m_pEssBind != nullptr)
	{
		m_pEssBind->Set(static_cast<double>(m_nbActiveBinds));
	}
}

void CEntitySubscriptionServiceClient::OnPlayerAddedToReplicationLayer(EntityId playerId)
{
	if (!gEnv->bClient && m_pReplicationModel->GetLocalHostType() == EHostType::Replicant && gEnv->bShardPersistence)
	{
		gEnv->pCIGServices->GetInternal()->GetSocialService()->GetPlayerParty(playerId).OnResolved(
			[playerId](CigResult<SSocialGroup, CigError>&& result)
			{
				if (result)
				{
					std::vector<EntityGraph::SSnapshotVariableGetRequest, TempAllocator<EntityGraph::SSnapshotVariableGetRequest>> requests;
					requests.emplace_back();
					requests.back().entitiyIds.push_back(playerId);
					requests.back().variableNames.push_back("PartyMarkerId");

					const SSocialGroup& socialGroup = result.GetSuccess();
					gEnv->pCIGServices->GetInternal()->GetShardGraphQueryApi()->GetSnapshotVariables(
						gEnv->GetShardId(),
						requests,
						static_cast<EProfiledSubsystem>(125)).OnResolved(
							[playerId, socialGroup](CigResult<std::map<EntityId, std::shared_ptr<IEntitySnapshot>>, CigError>&& snapshotResult)
							{
								if (snapshotResult)
								{
									EntityId partyMarkerId;
									const std::map<EntityId, std::shared_ptr<IEntitySnapshot>>& snapshots = snapshotResult.GetSuccess();
									if (snapshots.size() == 1)
									{
										snapshots.begin()->second->Get<EntityId>("PartyMarkerId", partyMarkerId);
									}

									STagEntitiesRequest tagRequest;
									tagRequest.entities.emplace_back(partyMarkerId);
									tagRequest.tags.emplace_back(gEnv->GetShardId());
									tagRequest.tags.emplace_back(CSCURN::MakeSocialGroup(socialGroup.id).Destruct().c_str());

									cigTrace(
										static_cast<ESeverity>(6),
										{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
										"Registering Party Marker to ESS",
										"Player entered shard: Registering party marker $$ for playerId $$",
										STraceScope::GetTraceId(),
										cigTraceFld_entityId<cigTraceFldDef_EntityId>(partyMarkerId),
										cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId));

									gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->TagEntities(tagRequest).OnResolved(
										[playerId, partyMarkerId](CigResult<STagEntitiesResponse, CigError>&& tagResult)
										{
											if (!tagResult)
											{
												if (tagResult.GetError().GetErrorCode() == grpc::StatusCode::ALREADY_EXISTS)
												{
													cigTrace(
														static_cast<ESeverity>(4),
														{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
														"ESS AddEntities warning",
														"Attempting to add tags to player marker's entity for playerId $$ with partyMarkerId $$, but they already exist. Error: $$",
														STraceScope::GetTraceId(),
														cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
														cigTraceFld_entityId<cigTraceFldDef_EntityId>(partyMarkerId),
														tagResult.GetError());
												}
												else
												{
													cigTrace(
														static_cast<ESeverity>(3),
														{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
														"ESS AddEntities failed",
														"Failed to tag entity for playerId $$ with partyMarkerId $$. Error: $$",
														STraceScope::GetTraceId(),
														cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
														cigTraceFld_entityId<cigTraceFldDef_EntityId>(partyMarkerId),
														tagResult.GetError());
												}
											}
										}).Detach();
								}
								else
								{
									cigTrace(
										static_cast<ESeverity>(3),
										{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(153) },
										"Registering party marker to ESS",
										"Unable to query snapshot variables for playerId: $$",
										STraceScope::GetTraceId(),
										cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId));
								}
							}).Detach();
				}
				else
				{
					if (result.GetError().GetErrorCode() != grpc::StatusCode::NOT_FOUND)
					{
						cigTrace(
							static_cast<ESeverity>(3),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"UntrackPlayerARMarker GetPlayerParty",
							"GetPlayerParty for playerId $$ failed. Error: $$",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
							result.GetError());
					}
				}
			}).Detach();

		SSubscribeRequest subscribeRequest;
		subscribeRequest.subscribers.emplace_back(playerId);
		subscribeRequest.tags.emplace_back(CSCURN(corpse, player, playerId).Destruct().c_str());
		subscribeRequest.tags.emplace_back(CSCURN(unattendedVehicle, vehicle, playerId).Destruct().c_str());
		subscribeRequest.tags.emplace_back(CSCURN(quantumtracepoint, vehicle, playerId).Destruct().c_str());

		gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->Subscribe(subscribeRequest).OnResolved(
			[playerId](CigResult<SSubscribeResponse, CigError>&& result)
			{
				if (result)
				{
					cigTrace(
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
						"Personal player markers subscription success",
						"Corpse, Unattended Vehicle and Quantum Tracepoint tags: subscription complete for playerId $$.",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId));
				}
				else if (result.GetError().GetErrorCode() == grpc::StatusCode::ALREADY_EXISTS)
				{
					cigTrace(
						static_cast<ESeverity>(4),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
						"Personal player markers subscription warning",
						"Attempting to add personal tags to playerId $$, but they already exist. Error: $$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						result.GetError());
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
						"Personal player markers subscription failed",
						"Failed to subscribe personal tags to playerId $$. Error: $$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
						result.GetError());
				}
			}).Detach();
	}
}

void CEntitySubscriptionServiceClient::OnPlayerRemovedFromReplicationLayer(CigPODWeakPtr<const CReplicatedEntity> pPlayer)
{
	if (gEnv->bClient || m_pReplicationModel->GetLocalHostType() != EHostType::Replicant || !gEnv->bShardPersistence)
	{
		return;
	}

	SRemoveEntitiesRequest removeEntitiesRequest;
	CRY_ASSERT(pPlayer.IsValid());
	const EntityId playerId = pPlayer->GetEntityId();

	pPlayer->ForEachChildRecursive(
		[&removeEntitiesRequest](CigPODWeakPtr<const CReplicatedEntity> pChild)
		{
			if (pChild->IsIndependentlyStreamable())
			{
				removeEntitiesRequest.entities.push_back(pChild->GetEntityId());
			}
		});

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
		"Unregistering Party Marker from ESS",
		"Player left shard: Unregistering independently streamable entities of playerId $$",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId));

	gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->RemoveEntities(removeEntitiesRequest).OnResolved(
		[playerId](CigResult<SRemoveEntitiesResponse, CigError>&&)
		{
		}).Detach();

	SUnsubscribeRequest unsubscribeRequest;
	unsubscribeRequest.subscribers.emplace_back(playerId);
	unsubscribeRequest.tags.emplace_back(CSCURN(corpse, player, playerId).Destruct().c_str());
	unsubscribeRequest.tags.emplace_back(CSCURN(unattendedVehicle, vehicle, playerId).Destruct().c_str());
	unsubscribeRequest.tags.emplace_back(CSCURN(quantumtracepoint, vehicle, playerId).Destruct().c_str());

	gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->Unsubscribe(unsubscribeRequest).OnResolved(
		[playerId](CigResult<SUnsubscribeResponse, CigError>&& result)
		{
			if (result)
			{
				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
					"Personal player markers unsubscription success",
					"Corpse, Unattended Vehicle and Quantum Tracepoint tags: unsubscription complete for playerId $$.",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId));
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
					"Personal player markers unsubscription failed",
					"Failed to unsubscribe personal tags from playerId $$. Error: $$",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
					result.GetError());
			}
		}).Detach();
}

void CEntitySubscriptionServiceClient::OnClientReadyToRequestESSBindings(EntityId playerId)
{
	if (!m_shardPushSubscription.IsValid())
	{
		m_shardPushSubscription = gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->SubscribeToPairSubscriptionUpdates(
			gEnv->GetShardId(),
			[this](SSubscriptionPairsPushEvent&& subscriptionPair)
			{
				static const cig::static_function_name fn(__FUNCSIG__);
				CryAutoLock<CIGCriticalSection> lock(m_pendingBindQueueCS, fn, true);

				if (static_cast<int>(subscriptionPair.eventType) == 1)
				{
					for (const std::pair<EntityId, EntityId>& pair : subscriptionPair.pairs)
					{
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"ESS Network Bindings",
							"Binding entityId $$ to playerId $$ via push",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(pair.second),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(pair.first));

						m_pendingBindQueue.push({ pair.second, pair.first, true });
						++m_nbActiveBinds;
					}
				}
				else if (static_cast<int>(subscriptionPair.eventType) == 2)
				{
					for (const std::pair<EntityId, EntityId>& pair : subscriptionPair.pairs)
					{
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"ESS Network Bindings",
							"Unbinding entityId $$ from playerId $$ via push",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(pair.second),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(pair.first));

						m_pendingBindQueue.push({ pair.second, pair.first, false });
						--m_nbActiveBinds;
					}
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(3),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
						"CEntitySubscriptionServiceClient",
						"Invalid event type received ",
						STraceScope::GetTraceId());
				}
			});
	}

	SQuerySubscriberEntitiesRequest request;
	request.subscribers.emplace_back(playerId);
	request.entities.emplace_back(playerId);
	request.tags.emplace_back(gEnv->GetShardId());

	gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->QuerySubscriberEntities(request).OnResolved(
		[this, playerId](CigResult<SQuerySubscriberEntitiesResponse, CigError>&& result)
		{
			if (result)
			{
				static const cig::static_function_name fn(__FUNCSIG__);
				CryAutoLock<CIGCriticalSection> lock(m_pendingBindQueueCS, fn, true);

				for (const std::pair<const EntityId, std::vector<EntityId>>& entry : result.GetSuccess().subscribers)
				{
					const EntityId subscriberId = entry.first;
					for (const EntityId entityId : entry.second)
					{
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"ESS Network Bindings",
							"Binding entityId $$ to playerId $$ via query (Player joined shard)",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(subscriberId));

						m_pendingBindQueue.push({ entityId, playerId, true });
					}
				}
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
					"OnPlayerAddedToReplicationLayer",
					"Failed to query subscriber entity for playerId $$. Error: $$",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_PlayerId>(playerId),
					result.GetError());
			}
		}).Detach();
}

void CEntitySubscriptionServiceClient::NotifyIndependentlyStreamableEntityRegistered(EntityId entityId)
{
	if (gEnv->bClient || m_pReplicationModel->GetLocalHostType() != EHostType::Replicant)
	{
		return;
	}

	if (!m_pReplicationModel->HasReplicatedEntity(entityId))
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
			"ESS Network Bindings",
			"Expecting existing entity in the RL: $$",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));
	}

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
		"ESS Network Bindings",
		"New IndependentlyStreamableEntity registered. Performing ESS query. EntityId $$.",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));

	SQuerySubscriberEntitiesRequest request;
	request.entities.emplace_back(entityId);
	request.tags.emplace_back(gEnv->GetShardId());

	gEnv->pCIGServices->GetInternal()->GetEntitySubscriptionService()->QuerySubscriberEntities(request).OnResolved(
		[this, entityId](CigResult<SQuerySubscriberEntitiesResponse, CigError>&& result)
		{
			if (result)
			{
				if (m_pReplicationModel != nullptr)
				{
					static const cig::static_function_name fn(__FUNCSIG__);
					CryAutoLock<CIGCriticalSection> lock(m_pendingBindQueueCS, fn, true);

					if (result.GetSuccess().subscribers.empty())
					{
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"ESS Network Bindings",
							"New IndependentlyStreamableEntity (EntityId $$) did not yield any results from the ESS query.",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));
					}

					for (const std::pair<const EntityId, std::vector<EntityId>>& entry : result.GetSuccess().subscribers)
					{
						const EntityId subscriberId = entry.first;
						cigTrace(
							static_cast<ESeverity>(6),
							{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
							"ESS Network Bindings",
							"Binding entityId $$ to playerId $$ via query (New IndependentlyStreamableEntity)",
							STraceScope::GetTraceId(),
							cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
							cigTraceFld_entityId<cigTraceFldDef_PlayerId>(subscriberId));

						m_pendingBindQueue.push({ entityId, subscriberId, true });
					}
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(4),
						{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
						"NotifyIndependentlyStreamableEntityRegistered",
						"Received result for query subscriber for entityId $$ but the replication model has been destroyed.",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));
				}
			}
			else
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(53) },
					"NotifyIndependentlyStreamableEntityRegistered",
					"Failed to query subscriber for entityId $$. Error: $$",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
					result.GetError());
			}
		}).Detach();
}
