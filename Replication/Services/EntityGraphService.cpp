#include "StdAfx.h"
#include "EntityGraphService.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <limits>
#include <utility>

#include <CigServices/ICIGPushSystem.h>
#include <CigServices/ICIGServices.h>
#include <CryCore/Assert/CigAssert.h>
#include <CryCore/Math/Cry_Math.h>
#include <CryCore/ToolsHelpers/CRC32.h>
#include <CrySystem/IConsole.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/TraceMacros.h>
#include <CryThreading/IJobManager.h>

#include "NetCVars.h"
#include "Network.h"
#include "Replication/ReplicatedEntity.h"
#include "Replication/ReplicatedEntityClassRegistry.h"
#include "Replication/ReplicatedEntityView.h"
#include "Replication/ReplicationModel.h"
#include "Replication/ReplicationViewEntityGraph.h"
#include "Serialized/SerializedEntityLayout.h"

SEntityGraphConfig::SEntityGraphConfig(StartupConfig::IConfigManager* pManager)
	: StartupConfig::IConfig(pManager, "net_rl", "entity_graph", "RL EntityGraph configuration")
	, query_variable_filtering(this, "query_variable_filtering", "Enable variable filtering in entity graph queries", false)
	, stow_variable_filtering(this, "stow_variable_filtering", "Enable variable filtering in entity graph stows", false)
{
}

static StartupConfig::SAutoRegisterConfig<SEntityGraphConfig> g_AutoRegConfigSEntityGraphConfig;

static sc::internal::services::entitygraph::v1::QueryPurpose ConvertPurpose(cig::eg::EQueryType purpose)
{
	switch (purpose)
	{
	case cig::eg::EUniverseQuery:
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_UNIVERSE;
	case cig::eg::EUnstreamableQuery:
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_UNSTREAMABLES;
	case cig::eg::EZoneQuery:
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_ZONE;
	case cig::eg::EUnstowQuery:
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_UNSTOW;
	case cig::eg::ECreationQuery:
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_CREATION;
	default:
		CRY_ASSERT_MESSAGE(false, "Unhandled purpose value");
		return sc::internal::services::entitygraph::v1::QUERY_PURPOSE_UNSPECIFIED;
	}
}

SQueryResponse::SQueryResponse(
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pQueryContext,
	SEntityGraphServiceQuery::SQueryResponseParams&& params,
	SReplicatedEntityBlockCreator&& allocationBlock)
	: m_response(std::move(response))
	, m_pQueryContext(std::move(pQueryContext))
	, m_params(std::move(params))
	, m_allocationBlock(std::move(allocationBlock))
{
}

CEntityGraphService::SRequestId::SRequestId(const STraceId& traceId, const char* pszCommandId)
	: m_traceId(traceId)
{
	uint64_t entityId = 0;
	uint64_t entitySeq = 0;
	uint32_t mutationSeq = 0;
	if (pszCommandId != nullptr && std::sscanf(pszCommandId, "eid:%llu, eseq:%llu, mseq:%u", &entityId, &entitySeq, &mutationSeq) == 3)
	{
		m_entityId = EntityId(entityId);
		m_entitySequenceNumber = CSequenceNumber<uint32_t>(static_cast<uint32_t>(entitySeq));
		m_mutationSequenceNumber = CSequenceNumber<uint32_t>(mutationSeq);
	}
}

std::string CEntityGraphService::SRequestId::ToString() const
{
	CryGUID uuid;
	gEnv->pSystem->GenerateUUID(uuid);

	CryStackStringT<char, 512> formatted;
	formatted.Format(
		"eid:%llu, eseq:%u, mseq:%u - %s",
		static_cast<unsigned long long>(m_entityId.m_value),
		static_cast<unsigned int>(m_entitySequenceNumber.GetValue()),
		static_cast<unsigned int>(m_mutationSequenceNumber.GetValue()),
		CryGUID::Destruct(uuid).c_str());
	return std::string(formatted.c_str(), formatted.length());
}

void CEntityGraphService::SQueryResponseQueue::Push(
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext,
	SEntityGraphServiceQuery::SQueryResponseParams&& params,
	size_t entityCount)
{
	std::shared_ptr<SQueryResponse> pEntry = std::make_shared<SQueryResponse>(
		std::move(response),
		std::move(pUserContext),
		std::move(params),
		SReplicatedEntityBlockCreator(entityCount));

	const uint32_t addedNodes = static_cast<uint32_t>(pEntry->m_response.body().results().nodes_size());
	m_nodeCount.fetch_add(addedNodes, std::memory_order_relaxed);

	m_queueLock.WLock();
	m_queue.push_back(std::move(pEntry));
	m_queueLock.WUnlock();
}

std::shared_ptr<SQueryResponse> CEntityGraphService::SQueryResponseQueue::Pop()
{
	m_queueLock.WLock();
	if (m_queue.empty())
	{
		m_queueLock.WUnlock();
		return std::shared_ptr<SQueryResponse>();
	}

	std::shared_ptr<SQueryResponse> pEntry = std::move(m_queue.front());
	m_queue.pop_front();
	m_queueLock.WUnlock();

	const uint32_t removedNodes = static_cast<uint32_t>(pEntry->m_response.body().results().nodes_size());
	m_nodeCount.fetch_sub(removedNodes, std::memory_order_relaxed);
	return pEntry;
}

bool CEntityGraphService::SQueryResponseQueue::IsEmpty()
{
	m_queueLock.RLock();
	const bool isEmpty = m_queue.empty();
	m_queueLock.RUnlock();
	return isEmpty;
}

size_t CEntityGraphService::SQueryResponseQueue::GetSize()
{
	m_queueLock.RLock();
	const size_t size = m_queue.size();
	m_queueLock.RUnlock();
	return size;
}

CEntityGraphService::CEntityGraphResponseProcessor::CEntityGraphResponseProcessor(
	const SEntityGraphServiceQuery::SQueryResponseParams& params,
	const SConnectionId& creatorConnectionId)
	: m_config(&gEnv->pStartupConfig->GetConfig<SEntityGraphConfig>())
	, m_params(&params)
	, m_creatorConnectionId(creatorConnectionId)
{
}

void CEntityGraphService::CEntityGraphResponseProcessor::ProcessNode(
	const sc::external::services::entitygraph::v1::Node& node,
	SReplicatedEntityBlockCreator& allocBlock,
	EntityId queryRoot,
	SQueryMetadata& metadata)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const sc::external::services::entitygraph::v1::NodeProperties& properties = node.properties();
	const sc::external::services::entitygraph::v1::EntityProperties& entityProperties = properties.entity_properties();
	const EntityId geid(entityProperties.geid());

	if (geid == queryRoot)
	{
		if (!entityProperties.unstowed_from_inventory_id().empty())
		{
			metadata.m_unstowedFrom = SInventoryId::FromString(entityProperties.unstowed_from_inventory_id().c_str());
		}
		metadata.m_ownerId = EntityId(entityProperties.owner_id());
	}

	CSerializedEntityLayout layout;
	std::unordered_map<
		EntityId,
		CSerializedEntityLayout,
		std::hash<EntityId>,
		std::equal_to<EntityId>,
		TempAllocator<std::pair<const EntityId, CSerializedEntityLayout>>>::iterator snapshotIt = m_processedSnapshots.find(geid);
	if (snapshotIt != m_processedSnapshots.end())
	{
		layout = std::move(snapshotIt->second);
		m_processedSnapshots.erase(snapshotIt);
	}

	if (!m_params->m_excludeRoot || geid != m_params->m_queryRoot)
	{
		if (geid != m_params->m_queryRoot && !m_params->m_recurseOn.empty())
		{
			for (int i = 0; i < entityProperties.labels_size(); ++i)
			{
				const sc::external::services::entitygraph::v1::EntityNodeLabel label = entityProperties.labels(i);
				const std::vector<sc::external::services::entitygraph::v1::EntityNodeLabel>::const_iterator labelIt =
					std::find(m_params->m_recurseOn.begin(), m_params->m_recurseOn.end(), label);
				if (labelIt != m_params->m_recurseOn.end())
				{
					m_recurseOnIds.emplace(geid, label);
					return;
				}
			}
		}

		SNetworkBindParams bindParams = CreateEntityNetworkBindParams(geid, properties, std::move(layout));
		const CigPODWeakPtr<CReplicatedEntity> pRepEnt = allocBlock.CreateNext(
			std::move(bindParams),
			m_creatorConnectionId,
			static_cast<uint32_t>(entityProperties.version()));

		if (pRepEnt && pRepEnt->IsUniverseRoot())
		{
			m_externalStreamingGroupRoots.insert(pRepEnt);
		}
		m_repEntMap.emplace(geid, pRepEnt);
	}
}

bool CEntityGraphService::CEntityGraphResponseProcessor::ProcessEdge(
	const sc::external::services::entitygraph::v1::EntityEdge& edge,
	const std::shared_ptr<SEntityGraphServiceQuery::SQueryContext>& pQueryContext)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (edge.type() != static_cast<sc::external::services::entitygraph::v1::EntityEdgeType>(1))
	{
		return true;
	}

	const EntityId startId(edge.start().entity_id());
	const EntityId endId(edge.end().entity_id());

	const std::unordered_map<
		EntityId,
		CigPODWeakPtr<CReplicatedEntity>,
		std::hash<EntityId>,
		std::equal_to<EntityId>,
		TempAllocator<std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>>>::iterator startIt = m_repEntMap.find(startId);
	const std::unordered_map<
		EntityId,
		CigPODWeakPtr<CReplicatedEntity>,
		std::hash<EntityId>,
		std::equal_to<EntityId>,
		TempAllocator<std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>>>::iterator endIt = m_repEntMap.find(endId);

	if (startIt != m_repEntMap.end())
	{
		const CigPODWeakPtr<CReplicatedEntity> pStartRepEnt = startIt->second;
		pStartRepEnt->SetParentAttachId(ConvertAttachmentTypeToItemPortDefId(edge.properties()));
		pStartRepEnt->m_parentId = endId;

		if (endIt != m_repEntMap.end())
		{
			pStartRepEnt->SetParent(endIt->second, false);
			return true;
		}

		m_externalStreamingGroupRoots.insert(pStartRepEnt);
		const bool bMatchesRoot = m_params->m_excludeRoot ? (endId == m_params->m_queryRoot) : (startId == m_params->m_queryRoot);
		if (!bMatchesRoot)
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"QueryResultUnknownEdge",
				"Child entity [$$] has parent [$$] outside of returned query results",
				STraceScope::GetTraceId(),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(startId),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(endId));
		}
		return true;
	}

	if (endIt == m_repEntMap.end())
	{
		return true;
	}

	for (const std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>& recursePair : m_recurseOnIds)
	{
		if (recursePair.first == startId)
		{
			return true;
		}
	}

	cigTrace(
		static_cast<ESeverity>(3),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
		"EdgeWithUnknownEntity",
		"Query result contains edge referencing unknown child entity [$$] for parent [$$]",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(startId),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(endId));

	pQueryContext->m_code = eEGRC_FAILED_DATA_HIERARCHY;
	if (pQueryContext->m_endCallback)
	{
		pQueryContext->m_endCallback(pQueryContext->m_code);
	}
	CleanupRequest();
	return false;
}

void CEntityGraphService::CEntityGraphResponseProcessor::CleanupRequest()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	for (const std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>& entry : m_repEntMap)
	{
		const CigPODWeakPtr<CReplicatedEntity> pRepEnt = entry.second;
		if (pRepEnt.IsValid())
		{
			CReplicatedEntity* pRaw = pRepEnt.Get();
			pRaw->~CReplicatedEntity();
			CryModuleFree(pRaw);
		}
	}
	m_repEntMap.clear();
}

SNetworkBindParams CEntityGraphService::CEntityGraphResponseProcessor::CreateEntityNetworkBindParams(
	EntityId entityId,
	const sc::external::services::entitygraph::v1::NodeProperties& properties,
	CSerializedEntityLayout&& layout)
{
	SNetworkBindParams bindParams;
	const sc::external::services::entitygraph::v1::EntityProperties& entityProperties = properties.entity_properties();
	const sc::external::services::entitygraph::v1::EntityLocation& location = properties.location();

	bindParams.m_entityId = entityId;
	bindParams.m_properties.m_flags = static_cast<EEntityFlags>(entityProperties.flags());

	const Vec3_tpl<double> pos(location.position().x(), location.position().y(), location.position().z());
	const Quat_tpl<double> quat(location.quaternion().w(), location.quaternion().x(), location.quaternion().y(), location.quaternion().z());
	const double scale = static_cast<double>(location.scale());

	const double quatLenSq = quat.v.x * quat.v.x + quat.v.y * quat.v.y + quat.v.z * quat.v.z + quat.w * quat.w;
	const bool bValidTransform = pos.IsValid()
		&& quat.IsValid()
		&& std::isfinite(scale)
		&& std::fabs(1.0 - quatLenSq) <= 0.05;
	if (bValidTransform)
	{
		bindParams.m_properties.m_transform.m_value.t = pos;
		bindParams.m_properties.m_transform.m_value.q = quat.GetNormalized();
		bindParams.m_properties.m_transform.m_value.s = scale;
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"NodePropertiesInvalidTransform",
			"Entity [$$] has invalid transform in entity graph response, pos: ($$, $$, $$) quat: ($$, $$, $$, $$) scale: $$",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			pos.x,
			pos.y,
			pos.z,
			quat.w,
			quat.v.x,
			quat.v.y,
			quat.v.z,
			scale);
	}

	bindParams.m_properties.m_replicatedTags.reserve(static_cast<size_t>(entityProperties.tags_size()));
	for (int i = 0; i < entityProperties.tags_size(); ++i)
	{
		bindParams.m_properties.m_replicatedTags.push_back(static_cast<uint32_t>(entityProperties.tags(i)));
	}

	bindParams.m_properties.m_bIsStreamingGroupRoot = false;
	for (int i = 0; i < entityProperties.labels_size(); ++i)
	{
		if (entityProperties.labels(i) == static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(2))
		{
			bindParams.m_properties.m_bIsStreamingGroupRoot = true;
			const float radius = entityProperties.streaming_radius();
			if (!std::isfinite(radius))
			{
				cigTrace(
					static_cast<ESeverity>(3),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
					"NodePropertiesInvalidRadius",
					"Entity [$$] has non-finite streaming radius $$",
					STraceScope::GetTraceId(),
					cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
					radius);
			}
			else if (radius >= 0.0f)
			{
				bindParams.m_properties.m_streamingGroupRadius.m_value = static_cast<double>(radius);
			}
			break;
		}
	}

	bindParams.m_entityClassCRC = static_cast<uint32_t>(entityProperties.class_guid_crc());
	bindParams.m_components.reserve(static_cast<size_t>(entityProperties.components_size()));
	for (int i = 0; i < entityProperties.components_size(); ++i)
	{
		SNetworkBindParams::SComponentInfo compInfo;
		compInfo.m_hashID = static_cast<uint32_t>(entityProperties.components(i));
		bindParams.m_components.push_back(compInfo);
	}

	bindParams.m_properties.m_ownership.m_ownerId = EntityId(entityProperties.owner_id());
	bindParams.m_properties.m_ownership.m_lastStatusChangeTime = CTimeValue(static_cast<int64_t>(entityProperties.ownership_timestamp()));
	bindParams.m_properties.m_ownership.m_status = static_cast<EItemOwnershipStatus>(entityProperties.ownership_status());
	bindParams.m_layout = std::move(layout);

	return bindParams;
}

uint32_t CEntityGraphService::CEntityGraphResponseProcessor::ConvertAttachmentTypeToItemPortDefId(
	const sc::external::services::entitygraph::v1::EntityEdgeProperties& properties)
{
	switch (static_cast<int>(properties.attachment_type()))
	{
	case 1:
		return static_cast<uint32_t>(properties.attachment_port_crc());
	case 2:
	{
		const uint32_t portCrc = static_cast<uint32_t>(properties.attachment_port_crc());
		if (portCrc == 649247729u || portCrc == 3593795836u)
		{
			return portCrc;
		}
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"Unhandled Attachment Type",
			"Unhandled attachment port crc [$$] for socket attachment type",
			STraceScope::GetTraceId(),
			portCrc);
		return 649247729u;
	}
	case 5:
		return 1186995890u;
	default:
		CRY_ASSERT_MESSAGE(false, "Missing AttachmentType case, this needs to be updated if new attachment types are added");
		return 649247729u;
	}
}

CEntityGraphService::CEntityGraphService(
	CReplicationViewEntityGraph& view,
	CAsyncClient<sc::internal::services::entitygraph::v1::EntityGraphService>& client)
	: m_config(&gEnv->pStartupConfig->GetConfig<SEntityGraphConfig>())
	, m_client(&client)
	, m_view(&view)
	, m_completeRequestQueue("entityGraph.completeRequestQueue")
{
	m_rateLimiter.InitControlMetricsListener();
	RegisterSubscriptions();
	InitEntityGraphStream();
}

CEntityGraphService::~CEntityGraphService()
{
	if (m_pStream && !m_pStream->IsClosed())
	{
		m_pStream->Close();
	}

	if (gEnv != nullptr && gEnv->pJobManager != nullptr)
	{
		for (SBackgroundWorkState& jobState : m_queryResponseQueue.m_runningJobStates)
		{
			gEnv->pJobManager->WaitForBackgroundJob(jobState);
		}
	}
}

void CEntityGraphService::InitEntityGraphStream()
{
	const int numStreams = CNetCVars::Get().net_entity_graph_stream_writer_num_streams->GetIVal();
	if (numStreams > 0)
	{
		SStreamWriterDesc<BidirectionalStreamDesc<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>> writerDesc;
		writerDesc.retries = static_cast<unsigned int>(-1);
		writerDesc.retry_policy = eRetryPolicy_Default;
		writerDesc.subsystem = PROFILE_NETWORK;
		writerDesc.onStreamStarted = [](unsigned int streamId)
		{
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"InitEntityGraphStream",
				"EntityGraphMutate stream started [StreamId: $$]",
				STraceScope::GetTraceId(),
				cigTraceFld_uint("StreamId", streamId));
		};
		writerDesc.onStreamClosed = [](unsigned int streamId)
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"InitEntityGraphStream",
				"EntityGraphMutate stream closed [StreamId: $$]",
				STraceScope::GetTraceId(),
				cigTraceFld_uint("StreamId", streamId));
		};
		writerDesc.onStreamMessage = [this](
			unsigned int,
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse&& response)
		{
			for (const sc::internal::services::entitygraph::v1::MutationResult& result : response.results())
			{
				const STraceId traceId;
				const SRequestId reqId(traceId, result.id().c_str());
				const bool bSuccess = result.status().code() == 0;
				if (reqId.m_entityId != INVALID_ENTITYID)
				{
					{
						CryAutoLock<CIGCriticalSection> lock(m_inflightTrackedUpdatesLock);
						const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(reqId.m_entityId);
						if (it != m_inflightTrackedUpdates.end() && it->second.m_requestId.m_mutationSequenceNumber == reqId.m_mutationSequenceNumber)
						{
							m_inflightTrackedUpdates.erase(it);
						}
					}

					CryAutoLock<CIGCriticalSection> ackLock(m_mutationAcknowledgmentQueueLock);
					SQueuedMutationAcknowledgment ack;
					ack.m_requestId = reqId;
					ack.m_acknowledgeSuccess = bSuccess;
					m_mutationAcknowledgmentQueue.push(ack);
				}
			}
		};
		writerDesc.onStreamError = [](unsigned int streamId, const CigError& error)
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"InitEntityGraphStream",
				"EntityGraphMutate stream error [StreamId: $$] error: $$",
				STraceScope::GetTraceId(),
				cigTraceFld_uint("StreamId", streamId),
				error);
			return eStreamErrorHandling_Retry;
		};

		m_pStreamWriter = std::make_unique<CAsyncStreamWriter<
			sc::internal::services::entitygraph::v1::EntityGraphService,
			SStreamWriterDesc<BidirectionalStreamDesc<
				sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
				sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>>>>(
			*m_client,
			&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncEntityMutationStream,
			std::move(writerDesc),
			static_cast<uint32_t>(numStreams),
			"EntityGraphMutate");
		return;
	}

	if (m_pStream)
	{
		m_pStream->Close();
		m_pStream.reset();
	}

	BidirectionalStreamDesc<
		sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
		sc::internal::services::entitygraph::v1::EntityMutationStreamRequest> desc;
	desc.retries = -1;
	desc.subsystem = PROFILE_NETWORK;
	desc.onWriteable = [this](
		SStreamWriterHandler<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest,
			SStreamResponseReaderWriterContext<
				sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
				sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>>& writer)
	{
		CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
		const float rateOverride = CNetCVars::Get().net_entity_graph_write_debug_leak_override;
		const float targetRate = (rateOverride > 0.0f) ? rateOverride : m_rateLimiter.GetRate();
		while (m_mutationSlidingWindow.m_sequenceUnsent < m_mutationSlidingWindow.m_sequenceNext)
		{
			if (targetRate > 0.0f && m_writeBucket.GetCurrentLevel() >= targetRate)
			{
				break;
			}
			const uint32_t diffFromBase =
				m_mutationSlidingWindow.m_sequenceUnsent.GetValue() - m_mutationSlidingWindow.m_sequenceUnacknowledged.GetValue();
			const size_t queueIndex = static_cast<size_t>(diffFromBase);
			if (queueIndex >= m_mutationSlidingWindow.m_queue.size())
			{
				break;
			}
			const SMutationSlidingWindow::SQueuedRequest& queuedReq = m_mutationSlidingWindow.m_queue.at(queueIndex);
			if (!writer.Write(queuedReq.m_request))
			{
				break;
			}
			m_writeBucket.Add(1.0f);
			++m_mutationSlidingWindow.m_sequenceUnsent;
			++m_mutationSlidingWindow.m_sends;
		}
	};
	desc.onMessage = [this](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>* pContext)
	{
		if (pContext == nullptr)
		{
			return;
		}

		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);

		for (const sc::internal::services::entitygraph::v1::MutationResult& result : pContext->reply.responses())
		{
			const STraceId traceId;
			const SRequestId reqId(traceId, result.id().c_str());
			const bool bSuccess = result.status().code() == 0;

			while (!m_mutationSlidingWindow.m_queue.empty())
			{
				const SMutationSlidingWindow::SQueuedRequest& front = m_mutationSlidingWindow.m_queue.front();
				if (front.m_requestId.m_mutationSequenceNumber > reqId.m_mutationSequenceNumber)
				{
					break;
				}
				if (front.m_requestId.m_mutationSequenceNumber == reqId.m_mutationSequenceNumber)
				{
					const float delaySec = static_cast<float>((now - front.m_asyncTimeAdded).GetSecondsAsDouble());
					const float blend = CNetCVars::Get().net_entity_graph_write_speed_blend;
					m_mutationSlidingWindow.m_delay = m_mutationSlidingWindow.m_delay * (1.0f - blend) + delaySec * blend;
				}
				m_mutationSlidingWindow.m_queue.pop_front();
				++m_mutationSlidingWindow.m_sequenceUnacknowledged;
			}

			if (reqId.m_entityId != INVALID_ENTITYID)
			{
				{
					CryAutoLock<CIGCriticalSection> trackedLock(m_inflightTrackedUpdatesLock);
					const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(reqId.m_entityId);
					if (it != m_inflightTrackedUpdates.end() && it->second.m_requestId.m_mutationSequenceNumber == reqId.m_mutationSequenceNumber)
					{
						m_inflightTrackedUpdates.erase(it);
					}
				}

				CryAutoLock<CIGCriticalSection> ackLock(m_mutationAcknowledgmentQueueLock);
				SQueuedMutationAcknowledgment ack;
				ack.m_requestId = reqId;
				ack.m_acknowledgeSuccess = bSuccess;
				m_mutationAcknowledgmentQueue.push(ack);
			}
		}
	};
	desc.onStart = [](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>*,
		bool bStarted)
	{
		if (bStarted)
		{
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"InitEntityGraphStream",
				"EntityGraphMutate stream started",
				STraceScope::GetTraceId());
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
				"InitEntityGraphStream",
				"EntityGraphMutate stream failed to start",
				STraceScope::GetTraceId());
		}
	};
	desc.onClosed = [this](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>* pContext)
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"InitEntityGraphStream",
			"EntityGraphMutate stream closed",
			STraceScope::GetTraceId());

		if (pContext != nullptr && pContext == m_pStream.get())
		{
			m_pStream.reset();
		}
	};

	m_pStream = m_client->CreateBidirectionalStream(
		&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncEntityMutationStream,
		std::move(desc));
	if (m_pStream)
	{
		m_pStream->Start(true, true);
	}
}

void CEntityGraphService::RegisterSubscriptions()
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::AttachCommand> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/commands/Attach/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;
	subscription.onMessage = [this](
		unsigned int,
		const sc::external::services::entitygraph::v1::AttachCommand& attachCmd,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		const EntityId entityId(attachCmd.child().entity_id());
		const CSequenceNumber<uint32_t> entitySeq(static_cast<uint32_t>(attachCmd.child().entity_sequence_number()));

		CryAutoLock<CIGCriticalSection> lock(m_inflightTrackedUpdatesLock);
		const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(entityId);
		if (it != m_inflightTrackedUpdates.end() && it->second.m_requestId.m_entitySequenceNumber == entitySeq)
		{
			m_inflightTrackedUpdates.erase(it);
		}
	};

	m_hierarchySubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::AttachCommand>(subscription);
}

bool CEntityGraphService::MutateEntity(CigPODWeakPtr<CReplicatedEntityView> pRepEntView, uint16_t dirtyFlags, bool isResend)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pRepEntView.IsValid())
	{
		return false;
	}

	const CigPODWeakPtr<CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
	if (!pRepEnt.IsValid())
	{
		return false;
	}

	const EntityId entityId = pRepEnt->GetEntityId();
	std::string partitioningKey;
	if (CNetCVars::Get().net_entity_graph_write_per_entity_partition_keys != 0)
	{
		partitioningKey = std::to_string(entityId.m_value);
	}
	else
	{
		CigPODWeakPtr<const CReplicatedEntity> pCursor = pRepEnt;
		EntityId rootId = entityId;
		while (pCursor.IsValid())
		{
			rootId = pCursor->GetEntityId();
			if (pCursor->IsReplicationRoot() || !pCursor->GetParent().IsValid())
			{
				break;
			}
			pCursor = pCursor->GetParent();
		}
		partitioningKey = std::to_string(rootId.m_value);
	}

	sc::internal::services::entitygraph::v1::EntityMutationStreamRequest msg;
	sc::external::services::entitygraph::v1::MutationArguments* pArgs = msg.mutable_mutation();
	sc::external::services::entitygraph::v1::MutationCommands* pCommands = pArgs->mutable_commands();

	uint16_t remainingFlags = dirtyFlags;
	bool bAddedCommand = false;
	bool bNeedsExpiry = false;

	if ((remainingFlags & 0x8Eu) != 0)
	{
		ChangeLocationCommand(pCommands->add_commands(), pRepEnt, remainingFlags);
		bAddedCommand = true;
		remainingFlags &= static_cast<uint16_t>(~0x8Eu);
	}

	if ((remainingFlags & 0x1u) != 0)
	{
		ChangeFlagsCommand(pCommands->add_commands(), pRepEnt);
		bAddedCommand = true;
		remainingFlags &= static_cast<uint16_t>(~0x1u);
	}

	if ((remainingFlags & 0x40u) != 0)
	{
		AddRemoveLabelsCommand(pCommands->add_commands(), pRepEnt);
		bAddedCommand = true;
		remainingFlags &= static_cast<uint16_t>(~0x40u);
	}

	if ((remainingFlags & 0x20u) != 0)
	{
		sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd = pCommands->add_commands();
		sc::external::services::entitygraph::v1::SetTagsCommand* pSetTags = pCmd->mutable_set_tags();
		pSetTags->set_entity_id(entityId.m_value);
		for (uint32_t tag : pRepEnt->GetReplicatedTags())
		{
			pSetTags->add_tags(tag);
		}
		bAddedCommand = true;
		remainingFlags &= static_cast<uint16_t>(~0x20u);
	}

	if ((remainingFlags & 0x800u) != 0)
	{
		const CCigDynamicBitSet<128>& dirtyVars = pRepEntView->GetActiveVariables();
		ChangeSnapshotCommand(pCommands->add_commands(), pRepEntView, dirtyVars);
		bAddedCommand = true;
		remainingFlags &= static_cast<uint16_t>(~0x800u);
	}

	if ((remainingFlags & 0x10u) != 0)
	{
		AttachCommand(pCommands->add_commands(), pRepEnt);
		AddHierarchyNotification(pArgs->add_notifications(), entityId);
		bAddedCommand = true;
		bNeedsExpiry = true;
		remainingFlags &= static_cast<uint16_t>(~0x10u);
	}

	if (!bAddedCommand)
	{
		return false;
	}

	pArgs->set_queueing(sc::external::services::entitygraph::v1::QUEUE_TYPE_FIFO);
	pArgs->set_partitioning_key(partitioningKey);

	if (bNeedsExpiry || pArgs->notifications_size() > 0)
	{
		const CTimeValue expiryTime = gEnv->pTimer->GetPosixTimeRaw() + CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_write_expiry_interval);
		pArgs->set_expiry(static_cast<uint64_t>(expiryTime.GetMilliSecondsAsInt64()));
	}

	SRequestId requestId(
		STraceScope::GetTraceId(),
		entityId,
		pRepEntView->GetLastChangeSeq(),
		CSequenceNumber<uint32_t>());

	if (m_pStreamWriter)
	{
		const std::string idStr = requestId.ToString();
		pArgs->set_id(idStr);

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"MutateEntityQueue",
			"Push mutate request to queue for Entity[$$] CommandId[$$] Partition[$$]",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_CommandId>(pArgs->id().c_str()),
			cigTraceFld_text<cigTraceFldDef_Partition>(pArgs->partitioning_key().c_str()));

		const CTimeValue asyncNow = gEnv->pTimer->GetAsyncTime();
		const uint32_t partitionHash = partitioningKey.empty()
			? 0u
			: CCrc32::Compute(partitioningKey.c_str(), partitioningKey.size());
		const bool bOk = m_pStreamWriter->push_message(partitionHash, msg, asyncNow, asyncNow, false);
		CRY_ASSERT_MESSAGE(bOk, "stream writer queue doesn't allow for more messages!");

		pRepEntView->OnWrittenUpdate();
		return true;
	}

	if (!m_pStream)
	{
		return false;
	}

	CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
	requestId.m_mutationSequenceNumber = m_mutationSlidingWindow.m_sequenceNext;
	pArgs->set_id(requestId.ToString());

	if (pArgs->notifications_size() > 0)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"MutateEntityQueue",
			"Push mutate request to queue for Entity[$$] CommandId[$$] Partition[$$]",
			STraceScope::GetTraceId(),
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
			cigTraceFld_text<cigTraceFldDef_CommandId>(pArgs->id().c_str()),
			cigTraceFld_text<cigTraceFldDef_Partition>(pArgs->partitioning_key().c_str()));

		const bool bQueueFull = m_mutationSlidingWindow.m_queue.size() >= 1000 && !isResend;
		AddToResendList(requestId, pRepEntView, dirtyFlags, bQueueFull);
	}

	if (m_mutationSlidingWindow.m_queue.size() < 1000)
	{
		pRepEntView->OnWrittenUpdate();
		const CTimeValue asyncNow = gEnv->pTimer->GetAsyncTime();

		SMutationSlidingWindow::SQueuedRequest queuedRequest;
		queuedRequest.m_asyncTimeAdded = asyncNow;
		queuedRequest.m_requestId = requestId;
		queuedRequest.m_request.Swap(&msg);
		m_mutationSlidingWindow.m_queue.push_back(std::move(queuedRequest));

		++m_mutationSlidingWindow.m_sequenceNext;
		m_pStream->Awake(0);
		return true;
	}

	const uint32_t unsentSeq = m_mutationSlidingWindow.m_sequenceUnsent.GetValue();
	const uint32_t unackedSeq = m_mutationSlidingWindow.m_sequenceUnacknowledged.GetValue();
	const uint32_t nextSeq = m_mutationSlidingWindow.m_sequenceNext.GetValue();
	cigTrace(
		static_cast<ESeverity>(4),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
		"Mutation Queue Full",
		"Mutation sliding window queue is full - entityId $$ queue information: capacity $$, size $$, numUnsent $$, numUnacked $$",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
		static_cast<uint64_t>(1000),
		static_cast<uint64_t>(m_mutationSlidingWindow.m_queue.size()),
		static_cast<int>(nextSeq - unsentSeq),
		static_cast<int>(unsentSeq - unackedSeq));

	return false;
}

void CEntityGraphService::AttachCommand(
	sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	sc::external::services::entitygraph::v1::AttachCommand* pAttach = pCmd->mutable_attach();
	pAttach->mutable_child()->set_entity_id(pRepEnt->GetEntityId().m_value);

	const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt->GetParent();
	if (pParent.IsValid())
	{
		pAttach->mutable_parent()->set_entity_id(pParent->GetEntityId().m_value);
	}
	else
	{
		pAttach->mutable_parent()->set_entity_id(pRepEnt->GetParentId().m_value);
	}

	sc::external::services::entitygraph::v1::EntityEdgeProperties* pEdgeProps = pAttach->mutable_properties();
	const uint32_t attachId = pRepEnt->GetParentAttachId();
	if (attachId == 1186995890u)
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(5));
	}
	else if (attachId == 649247729u || attachId == 3593795836u)
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(2));
		pEdgeProps->set_attachment_port_crc(attachId);
	}
	else
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(1));
		pEdgeProps->set_attachment_port_crc(attachId);
	}
}

void CEntityGraphService::ChangeLocationCommand(
	sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	uint16_t dirtyFlags)
{
	sc::external::services::entitygraph::v1::ChangeLocationCommand* pChangeLoc = pCmd->mutable_change_location();
	pChangeLoc->set_entity_id(pRepEnt->GetEntityId().m_value);

	const QuatTS_tpl<double>& transform = pRepEnt->GetTransform().Get();
	sc::external::services::entitygraph::v1::EntityLocation* pLoc = pChangeLoc->mutable_location();
	if ((dirtyFlags & 0x2u) != 0)
	{
		sc::external::services::entitygraph::v1::Vec3* pProtoPos = pLoc->mutable_position();
		pProtoPos->set_x(static_cast<float>(transform.t.x));
		pProtoPos->set_y(static_cast<float>(transform.t.y));
		pProtoPos->set_z(static_cast<float>(transform.t.z));
	}
	if ((dirtyFlags & 0x4u) != 0)
	{
		sc::external::services::entitygraph::v1::Quaternion* pProtoQuat = pLoc->mutable_quaternion();
		pProtoQuat->set_w(static_cast<float>(transform.q.w));
		pProtoQuat->set_x(static_cast<float>(transform.q.v.x));
		pProtoQuat->set_y(static_cast<float>(transform.q.v.y));
		pProtoQuat->set_z(static_cast<float>(transform.q.v.z));
	}
	if ((dirtyFlags & 0x8u) != 0)
	{
		pLoc->set_scale(static_cast<float>(transform.s));
	}
}

void CEntityGraphService::ChangeFlagsCommand(
	sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	sc::external::services::entitygraph::v1::ChangeFlagsCommand* pChangeFlags = pCmd->mutable_change_flags();
	pChangeFlags->set_entity_id(pRepEnt->GetEntityId().m_value);
	pChangeFlags->set_flags(pRepEnt->GetFlags());
}

void CEntityGraphService::AddRemoveLabelsCommand(
	sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	sc::external::services::entitygraph::v1::AddRemoveLabelsCommand* pLabelsCmd = pCmd->mutable_add_remove_labels();
	pLabelsCmd->set_entity_id(pRepEnt->GetEntityId().m_value);

	if (pRepEnt->IsStreamingGroupRoot())
	{
		pLabelsCmd->add_add_labels(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(2));
	}
	else
	{
		pLabelsCmd->add_remove_labels(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(2));
	}
}

void CEntityGraphService::ChangeSnapshotCommand(
	sc::external::services::entitygraph::v1::EntityGraphCommand* pCmd,
	CigPODWeakPtr<CReplicatedEntityView> pRepView,
	const CCigDynamicBitSet<128>& dirtyVariables)
{
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepView->GetReplicatedEntity();
	sc::external::services::entitygraph::v1::ChangeSnapshotCommand* pSnapshotCmd = pCmd->mutable_change_snapshot();
	pSnapshotCmd->set_entity_id(pRepEnt->GetEntityId().m_value);

	SetSnapshotData(
		*pSnapshotCmd->mutable_snapshot(),
		pRepEnt->GetLayout(),
		dirtyVariables,
		ESerializedVariableFilterFlags::eSVF_None);
}

void CEntityGraphService::SyncCommandForEntity(
	sc::external::services::entitygraph::v1::SyncCommand* pCmd,
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView,
	EntityId rootEntityId)
{
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepEntView->GetReplicatedEntity();
	pCmd->set_entity_id(pRepEnt->GetEntityId().m_value);

	sc::external::services::entitygraph::v1::SyncCommand_Body* pBody = pCmd->mutable_body();
	if (pRepEnt->GetEntityId() != rootEntityId)
	{
		SyncParent(pBody, pRepEnt);
	}

	sc::external::services::entitygraph::v1::SyncCommandEntityProperties* pProps = pBody->mutable_properties();
	pProps->set_class_guid_crc(pRepEnt->GetEntityClassCRC());
	pProps->set_flags(pRepEnt->GetFlags());
	pProps->set_streaming_radius(static_cast<float>(pRepEnt->GetStreamingGroupRadius().m_value));
	pProps->set_owner_id(pRepEnt->GetOwnerId().m_value);
	pProps->set_ownership_timestamp(pRepEnt->GetOwnershipLastStatusChangeTime().GetValue());
	pProps->set_ownership_status(static_cast<sc::external::services::entitygraph::v1::OwnershipStatus>(pRepEnt->GetOwnershipStatus()));

	for (const SNetworkBindParams::SComponentInfo& compInfo : pRepEnt->GetComponents())
	{
		pProps->add_components(compInfo.m_hashID);
	}

	for (uint32_t tag : pRepEnt->GetReplicatedTags())
	{
		pProps->add_tags(tag);
	}

	if (pRepEnt->IsStreamingGroupRoot())
	{
		pProps->add_labels(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(2));
	}

	SyncLocation(pProps, pRepEnt, 0xEu);
	SyncPartialSnapshot(pBody, pRepEntView, 0);
}

void CEntityGraphService::SyncParent(
	sc::external::services::entitygraph::v1::SyncCommand_Body* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt)
{
	const CigPODWeakPtr<const CReplicatedEntity> pParent = pRepEnt->GetParent();
	if (!pParent.IsValid() && pRepEnt->GetParentId() == INVALID_ENTITYID)
	{
		return;
	}

	sc::external::services::entitygraph::v1::AttachCommand* pAttach = pCmd->mutable_attach();
	pAttach->mutable_child()->set_entity_id(pRepEnt->GetEntityId().m_value);
	pAttach->mutable_parent()->set_entity_id(
		pParent.IsValid() ? pParent->GetEntityId().m_value : pRepEnt->GetParentId().m_value);

	sc::external::services::entitygraph::v1::EntityEdgeProperties* pEdgeProps = pAttach->mutable_properties();
	const uint32_t attachId = pRepEnt->GetParentAttachId();
	if (attachId == 1186995890u)
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(5));
	}
	else if (attachId == 649247729u || attachId == 3593795836u)
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(2));
		pEdgeProps->set_attachment_port_crc(attachId);
	}
	else
	{
		pEdgeProps->set_attachment_type(static_cast<sc::external::services::entitygraph::v1::AttachmentType>(1));
		pEdgeProps->set_attachment_port_crc(attachId);
	}
}

void CEntityGraphService::SyncLocation(
	sc::external::services::entitygraph::v1::SyncCommandEntityProperties* pCmd,
	CigPODWeakPtr<const CReplicatedEntity> pRepEnt,
	uint16_t dirtyFlags)
{
	const QuatTS_tpl<double>& transform = pRepEnt->GetTransform().Get();
	sc::external::services::entitygraph::v1::EntityLocation* pLoc = pCmd->mutable_location();
	if ((dirtyFlags & 0x2u) != 0)
	{
		sc::external::services::entitygraph::v1::Vec3* pProtoPos = pLoc->mutable_position();
		pProtoPos->set_x(static_cast<float>(transform.t.x));
		pProtoPos->set_y(static_cast<float>(transform.t.y));
		pProtoPos->set_z(static_cast<float>(transform.t.z));
	}
	if ((dirtyFlags & 0x4u) != 0)
	{
		sc::external::services::entitygraph::v1::Quaternion* pProtoQuat = pLoc->mutable_quaternion();
		pProtoQuat->set_w(static_cast<float>(transform.q.w));
		pProtoQuat->set_x(static_cast<float>(transform.q.v.x));
		pProtoQuat->set_y(static_cast<float>(transform.q.v.y));
		pProtoQuat->set_z(static_cast<float>(transform.q.v.z));
	}
	if ((dirtyFlags & 0x8u) != 0)
	{
		pLoc->set_scale(static_cast<float>(transform.s));
	}
}

void CEntityGraphService::SyncPartialSnapshot(
	sc::external::services::entitygraph::v1::SyncCommand_Body* pCmd,
	CigPODWeakPtr<CReplicatedEntityView> pRepView,
	uint32_t version)
{
	const CigPODWeakPtr<const CReplicatedEntity> pRepEnt = pRepView->GetReplicatedEntity();
	const CSerializedEntityLayout& layout = pRepEnt->GetLayout();

	std::vector<bool> variableMask(layout.GetNumVariables(), true);
	sc::external::services::entitygraph::v1::EntitySnapshot* pSnapshot = pCmd->mutable_snapshot();
	pSnapshot->set_version(version);

	const ESerializedVariableFilterFlags passFilter =
		m_config->stow_variable_filtering.m_value
			? ESerializedVariableFilterFlags::eSVF_Type_Persistence
			: ESerializedVariableFilterFlags::eSVF_None;
	SetSnapshotData(*pSnapshot, layout, variableMask, passFilter);
}

static bool IsVariableBitSet(const CCigDynamicBitSet<128>& bitSet, uint16_t index)
{
	return bitSet.Test(index);
}

static bool IsVariableBitSet(const std::vector<bool>& bitSet, uint16_t index)
{
	return index < bitSet.size() && bitSet[index];
}

template <typename TBitSet>
void CEntityGraphService::SetSnapshotData(
	sc::external::services::entitygraph::v1::EntitySnapshot& snapshot,
	const CSerializedEntityLayout& layout,
	const TBitSet& bitSet,
	ESerializedVariableFilterFlags passFilter)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const uint16_t numVariables = layout.GetNumVariables();
	for (uint16_t varIndex = 0; varIndex < numVariables; ++varIndex)
	{
		if (!IsVariableBitSet(bitSet, varIndex))
		{
			continue;
		}

		const CSerializedEntityLayout::SVariable& variable = layout.GetVariable(varIndex);
		if (passFilter != ESerializedVariableFilterFlags::eSVF_None && (variable.m_filterFlags & passFilter) == 0)
		{
			continue;
		}

		sc::external::services::entitygraph::v1::EntityVariable* pVar = snapshot.add_variables();
		pVar->set_name_crc(variable.m_nameHash);
		pVar->set_type(static_cast<sc::external::services::entitygraph::v1::VariableType>(variable.m_typeId));

		if (!variable.m_buffer.empty())
		{
			pVar->set_data(variable.m_buffer.data(), variable.m_buffer.size());
		}
	}
}

template void CEntityGraphService::SetSnapshotData<CCigDynamicBitSet<128>>(
	sc::external::services::entitygraph::v1::EntitySnapshot& snapshot,
	const CSerializedEntityLayout& layout,
	const CCigDynamicBitSet<128>& bitSet,
	ESerializedVariableFilterFlags passFilter);

template void CEntityGraphService::SetSnapshotData<std::vector<bool>>(
	sc::external::services::entitygraph::v1::EntitySnapshot& snapshot,
	const CSerializedEntityLayout& layout,
	const std::vector<bool>& bitSet,
	ESerializedVariableFilterFlags passFilter);

void CEntityGraphService::AddToResendList(
	const SRequestId& requestId,
	CigPODWeakPtr<CReplicatedEntityView> pRepEntView,
	uint16_t dirtyFlags,
	bool bQueueFull)
{
	CryAutoLock<CIGCriticalSection> lock(m_inflightTrackedUpdatesLock);

	const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(requestId.m_entityId);
	if (it != m_inflightTrackedUpdates.end())
	{
		if (bQueueFull)
		{
			it->second.m_dirtyFlags |= dirtyFlags;
			return;
		}

		it->second.m_requestId = requestId;
		it->second.m_dirtyFlags |= dirtyFlags;
		it->second.m_pRepEntView = pRepEntView;
	}
	else
	{
		SResendableRequest resendReq;
		resendReq.m_requestId = requestId;
		resendReq.m_dirtyFlags = dirtyFlags;
		resendReq.m_pRepEntView = pRepEntView;
		m_inflightTrackedUpdates.emplace(requestId.m_entityId, resendReq);
	}

	QueueResendTimer(requestId);
}

void CEntityGraphService::QueueResendTimer(const SRequestId& requestId)
{
	const float resendInterval = CNetCVars::Get().net_entity_graph_write_resend_interval;
	const CTimeValue targetTime = gEnv->pTimer->GetAsyncTime() + CTimeValue::FromSeconds(resendInterval);

	m_timer.AddTimer(
		targetTime,
		[this, requestId](NetTimerId, void*, CTimeValue)
		{
			bool bShouldPushTrace = false;
			const STraceId zeroTrace;
			if (std::memcmp(&requestId.m_traceId, &zeroTrace, sizeof(STraceId)) != 0)
			{
				bShouldPushTrace = true;
				STraceScope::Push(requestId.m_traceId);
			}

			CryAutoLock<CIGCriticalSection> lock(m_inflightTrackedUpdatesLock);
			const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(requestId.m_entityId);
			if (it != m_inflightTrackedUpdates.end()
				&& it->second.m_requestId.m_mutationSequenceNumber == requestId.m_mutationSequenceNumber)
			{
				if (it->second.m_pRepEntView.IsValid())
				{
					const CTimeValue expiryValue = CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_write_expiry_interval);
					CryStringT<char> expiryStr;
					expiryValue.StringifyAsMilliseconds(expiryStr);

					cigTrace(
						static_cast<ESeverity>(6),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
						"Mutate Entity Timed Out",
						"Tracked mutate has timed out, resending message... eid:$$ eseq:$$ mseq:$$ expiry:$$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(it->second.m_requestId.m_entityId),
						cigTraceFld_ulong<cigTraceFldDef_SequenceId>(it->second.m_requestId.m_entitySequenceNumber.GetValue()),
						cigTraceFld_ulong<cigTraceFldDef_SequenceId>(it->second.m_requestId.m_mutationSequenceNumber.GetValue()),
						expiryStr);

					MutateEntity(it->second.m_pRepEntView, it->second.m_dirtyFlags, true);
				}
				else
				{
					cigTrace(
						static_cast<ESeverity>(6),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
						"Mutate Entity Timed Out Invalid View",
						"Tracked mutate timed out with invalid entity view eid:$$ eseq:$$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(it->second.m_requestId.m_entityId),
						cigTraceFld_ulong<cigTraceFldDef_SequenceId>(it->second.m_requestId.m_entitySequenceNumber.GetValue()));
					m_inflightTrackedUpdates.erase(it);
				}
			}

			if (bShouldPushTrace)
			{
				STraceScope::Pop();
			}
		},
		nullptr);
}

void CEntityGraphService::AddHierarchyNotification(
	sc::external::services::entitygraph::v1::NotificationBehavior* pNotificationBehavior,
	EntityId entityId)
{
	sc::external::services::entitygraph::v1::NotifyDestination* pNotifyDest = pNotificationBehavior->mutable_destination();
	pNotifyDest->clear_destination();

	sc::external::services::push::v1::PushDestination* pPushDest = pNotifyDest->mutable_push();
	CryStackStringT<char, 512> topicStr;
	topicStr.Format("replication/commands/Attach/%llu", static_cast<unsigned long long>(entityId.m_value));
	*pPushDest->add_topics() = topicStr.c_str();
}

uint32_t CEntityGraphService::UpdateWrite(uint32_t maxMutations)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const CTimeValue asyncNow = gEnv->pTimer->GetAsyncTime();
	if (m_pStreamWriter)
	{
		static cig_trace::details::SFrequencyContext frequencyContext;
		const bool bShouldTrace = cig_trace::details::getFrequencyContext(frequencyContext, CTimeValue::FromSeconds(15.0f));
		m_pStreamWriter->Update(asyncNow, bShouldTrace, "EntityGraphMutateQueueStats");
		return maxMutations;
	}

	m_timer.Update();

	if (!m_pStream)
	{
		return 0;
	}

	uint32_t numUnsent = 0;
	uint32_t numSends = 0;
	{
		CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
		numUnsent = m_mutationSlidingWindow.m_sequenceNext.GetValue() - m_mutationSlidingWindow.m_sequenceUnsent.GetValue();
		numSends = m_mutationSlidingWindow.m_sends;
		m_mutationSlidingWindow.m_sends = 0;
	}

	static CTimeValue s_lastWriteUpdate = asyncNow;
	const float elapsedSec = static_cast<float>((asyncNow - s_lastWriteUpdate).GetSecondsAsDouble());
	s_lastWriteUpdate = asyncNow;
	const float achievedRate = (elapsedSec > 0.0f) ? (static_cast<float>(numSends) / elapsedSec) : 0.0f;

	m_rateLimiter.UpdateRate(asyncNow, numSends, achievedRate);
	const float rateOverride = CNetCVars::Get().net_entity_graph_write_debug_leak_override;
	const float targetRate = (rateOverride > 0.0f) ? rateOverride : m_rateLimiter.GetRate();
	m_writeBucket.Leak(asyncNow, targetRate);

	if (numUnsent > 0 && (targetRate <= 0.0f || m_writeBucket.GetCurrentLevel() < targetRate))
	{
		m_pStream->Awake(0);
	}

	const uint32_t maxAllowedQueued = static_cast<uint32_t>(CNetCVars::Get().net_entity_graph_write_max_queued);
	if (numUnsent >= maxAllowedQueued)
	{
		return 0;
	}

	const uint32_t remainingQueueBudget = maxAllowedQueued - numUnsent;
	return std::min(maxMutations, remainingQueueBudget);
}

void CEntityGraphService::RequestZoneHosts(
	EntityId entityId,
	std::shared_ptr<CFunctorQueue> pQueue,
	CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
	CigFunction<bool(EEntityGraphResponseCode)>&& endCallback)
{
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext = std::make_shared<SEntityGraphServiceQuery::SQueryContext>();
	pUserContext->m_streamingGroupCallback = std::move(streamingGroupCallback);
	pUserContext->m_endCallback = std::move(endCallback);
	pUserContext->m_pQueue = pQueue;
	pUserContext->m_queryType = cig::eg::EZoneQuery;

	SendZoneHostsQueryRequest(entityId, true, std::move(pUserContext));
}

void CEntityGraphService::SendZoneHostsQueryRequest(
	EntityId rootEntityId,
	bool bExcludeRoot,
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext)
{
	const STraceId zeroTrace;
	const bool bPushedTrace = std::memcmp(&pUserContext->m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
	if (bPushedTrace)
	{
		STraceScope::Push(pUserContext->m_traceId);
	}

	SEntityGraphServiceQuery_ZoneHosts query(std::move(pUserContext), &m_stats);
	query.m_queryRoot = rootEntityId;
	query.m_bExcludeRoot = bExcludeRoot;
	query.m_deadline = CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_query_zone_hosts_deadline);

	SendAsyncStreamingRequest(
		std::move(query),
		&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncEntityQueryStream);

	if (bPushedTrace)
	{
		STraceScope::Pop();
	}
}

void CEntityGraphService::RequestStreamingGroup(
	EntityId entityId,
	CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
	CigFunction<bool(EEntityGraphResponseCode)>&& endCallback,
	cig::eg::EQueryType queryType)
{
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext = std::make_shared<SEntityGraphServiceQuery::SQueryContext>();
	pUserContext->m_streamingGroupCallback = std::move(streamingGroupCallback);
	pUserContext->m_endCallback = std::move(endCallback);
	pUserContext->m_queryType = queryType;

	SendStreamingGroupQueryRequest(entityId, std::move(pUserContext));
}

void CEntityGraphService::SendStreamingGroupQueryRequest(
	EntityId rootEntityId,
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext)
{
	const STraceId zeroTrace;
	const bool bPushedTrace = std::memcmp(&pUserContext->m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
	if (bPushedTrace)
	{
		STraceScope::Push(pUserContext->m_traceId);
	}

	SEntityGraphServiceQuery_StreamingGroup query(std::move(pUserContext), &m_stats);
	query.m_queryRoot = rootEntityId;
	query.m_deadline = CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_query_streaming_group_deadline);

	SendAsyncStreamingRequest(
		std::move(query),
		&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncEntityQueryStream);

	if (bPushedTrace)
	{
		STraceScope::Pop();
	}
}

void CEntityGraphService::RequestUniverseUnstreamables(
	CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)>&& streamingGroupCallback,
	CigFunction<bool(EEntityGraphResponseCode)>&& endCallback)
{
	std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pUserContext = std::make_shared<SEntityGraphServiceQuery::SQueryContext>();
	pUserContext->m_streamingGroupCallback = std::move(streamingGroupCallback);
	pUserContext->m_endCallback = std::move(endCallback);
	pUserContext->m_queryType = cig::eg::EUnstreamableQuery;

	const STraceId zeroTrace;
	const bool bPushedTrace = std::memcmp(&pUserContext->m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
	if (bPushedTrace)
	{
		STraceScope::Push(pUserContext->m_traceId);
	}

	SEntityGraphServiceQuery_UniverseUnstreamables query(std::move(pUserContext), &m_stats);
	query.m_queryRoot = EntityId(static_cast<uint64_t>(-4));
	query.m_deadline = CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_query_universe_unstreamables_deadline);

	SendAsyncStreamingRequest(
		std::move(query),
		&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncEntityQueryStream);

	if (bPushedTrace)
	{
		STraceScope::Pop();
	}
}

void CEntityGraphService::QueueEntityQueryResponse(
	SEntityGraphServiceQuery::SQueryResponseParams&& params,
	const std::shared_ptr<SEntityGraphServiceQuery::SQueryContext>& pUserContext,
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response)
{
	const size_t entityCount = static_cast<size_t>(response.body().results().nodes_size());
	m_queryResponseQueue.Push(std::move(response), pUserContext, std::move(params), entityCount);
}

void CEntityGraphService::UpdateResponseQueues()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (m_queryResponseQueue.IsEmpty())
	{
		return;
	}

	const uint32_t maxParallelJobs = static_cast<uint32_t>(CNetCVars::Get().net_entity_graph_query_parallel_processing_queue_count);
	const uint32_t kickMultiplier = static_cast<uint32_t>(CNetCVars::Get().net_entity_graph_query_parallel_processing_kick_multiplier);
	const uint32_t targetJobs = std::max(1u, maxParallelJobs);

	if (m_queryResponseQueue.m_runningJobStates.size() < targetJobs)
	{
		m_queryResponseQueue.m_runningJobStates.resize(targetJobs);
	}

	const uint32_t queuedNodes = m_queryResponseQueue.m_nodeCount.load(std::memory_order_relaxed);
	const uint32_t jobsToKick = (kickMultiplier > 0 && queuedNodes > 0)
		? std::min(targetJobs, 1u + queuedNodes / kickMultiplier)
		: 1u;

	for (uint32_t i = 0; i < jobsToKick; ++i)
	{
		SBackgroundWorkState& jobState = m_queryResponseQueue.m_runningJobStates[i];
		if (!jobState.IsRunning())
		{
			gEnv->pJobManager->AddBackgroundJob(
				[this]()
				{
					RunResponseQueueProcessor();
				},
				jobState,
				"EntityGraphResponseProcessor");
		}
	}
}

void CEntityGraphService::RunResponseQueueProcessor()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	const CTimeValue startTime = gEnv->pTimer->GetAsyncTime();
	const float maxProcessingSec = CNetCVars::Get().net_entity_graph_query_response_processing_max_seconds;

	while (true)
	{
		std::shared_ptr<SQueryResponse> pResponse = m_queryResponseQueue.Pop();
		if (!pResponse)
		{
			break;
		}

		ProcessQueryResponse(std::move(pResponse));

		const CTimeValue elapsed = gEnv->pTimer->GetAsyncTime() - startTime;
		if (maxProcessingSec > 0.0f && static_cast<float>(elapsed.GetSecondsAsDouble()) >= maxProcessingSec)
		{
			break;
		}
	}
}

void CEntityGraphService::ProcessQueryResponse(std::shared_ptr<SQueryResponse>&& pResponse)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pResponse || !pResponse->m_pQueryContext)
	{
		return;
	}

	const CTimeValue totalStart = gEnv->pTimer->GetAsyncTime();
	const STraceId zeroTrace;
	const bool bPushedTrace = std::memcmp(&pResponse->m_pQueryContext->m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
	if (bPushedTrace)
	{
		STraceScope::Push(pResponse->m_pQueryContext->m_traceId);
	}

	CEntityGraphResponseProcessor processor(pResponse->m_params, m_view->GetConnectionId());
	const sc::external::services::entitygraph::v1::QueryResults& results = pResponse->m_response.body().results();

	const CTimeValue snapshotStart = gEnv->pTimer->GetAsyncTime();
	for (int i = 0; i < results.snapshots_size(); ++i)
	{
		const sc::external::services::entitygraph::v1::EntitySnapshot& snapshot = results.snapshots(i);
		CSerializedEntityLayout layout;
		for (int v = 0; v < snapshot.variables_size(); ++v)
		{
			const sc::external::services::entitygraph::v1::EntityVariable& var = snapshot.variables(v);
			const uint32_t varSize = static_cast<uint32_t>(var.data().size());
			CSerializedEntityLayout::SVariable& variable = layout.AddVariable(
				static_cast<uint32_t>(var.name_crc()),
				static_cast<uint32_t>(var.type()),
				0xFFFFu,
				ESerializedVariableFilterFlags::eSVF_None,
				varSize,
				true);
			if (varSize > 0)
			{
				std::memcpy(variable.m_buffer.data(), var.data().data(), varSize);
				variable.m_cachedCrc = variable.m_buffer.get_crc32();
			}
		}
		processor.m_processedSnapshots.emplace(EntityId(snapshot.entity_id()), std::move(layout));
	}
	const CTimeValue snapshotDuration = gEnv->pTimer->GetAsyncTime() - snapshotStart;

	SQueryMetadata metadata;

	const CTimeValue nodeStart = gEnv->pTimer->GetAsyncTime();
	for (int i = 0; i < results.nodes_size(); ++i)
	{
		processor.ProcessNode(
			results.nodes(i),
			pResponse->m_allocationBlock,
			pResponse->m_params.m_queryRoot,
			metadata);
	}
	const CTimeValue nodeDuration = gEnv->pTimer->GetAsyncTime() - nodeStart;

	const CTimeValue edgeStart = gEnv->pTimer->GetAsyncTime();
	bool bEdgesOk = true;
	for (int i = 0; i < results.edges_size(); ++i)
	{
		if (!processor.ProcessEdge(results.edges(i), pResponse->m_pQueryContext))
		{
			bEdgesOk = false;
			break;
		}
	}
	const CTimeValue edgeDuration = gEnv->pTimer->GetAsyncTime() - edgeStart;
	const CTimeValue totalDuration = gEnv->pTimer->GetAsyncTime() - totalStart;

	m_stats.OnQueryProcessingComplete(
		pResponse->m_pQueryContext->m_queryType,
		static_cast<uint32_t>(results.nodes_size()),
		static_cast<uint32_t>(results.snapshots_size()),
		static_cast<uint32_t>(results.edges_size()),
		snapshotDuration,
		nodeDuration,
		edgeDuration,
		totalDuration);

	if (bEdgesOk)
	{
		std::shared_ptr<SEntityGraphServiceQuery::SQueryContext> pContext = pResponse->m_pQueryContext;
		const EntityId queryRoot = pResponse->m_params.m_queryRoot;
		const bool bExcludeRoot = pResponse->m_params.m_excludeRoot;
		const std::set<
			CigPODWeakPtr<CReplicatedEntity>,
			std::less<CigPODWeakPtr<CReplicatedEntity>>,
			TempAllocator<CigPODWeakPtr<CReplicatedEntity>>> externalRoots = std::move(processor.m_externalStreamingGroupRoots);
		const std::set<
			std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>,
			std::less<std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>>,
			TempAllocator<std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>>> recurseOnIds = std::move(processor.m_recurseOnIds);

		std::shared_ptr<CFunctorQueue> pTargetQueue = pContext->m_pQueue;
		CFunctorQueue& targetQueue = pTargetQueue ? *pTargetQueue : m_completeRequestQueue;
		for (const CigPODWeakPtr<CReplicatedEntity>& pRoot : externalRoots)
		{
			if (!pRoot.IsValid())
			{
				continue;
			}
			targetQueue.Push([pContext, pRoot, metadata]() mutable
			{
				if (pContext->m_streamingGroupCallback)
				{
					pContext->m_streamingGroupCallback(pRoot, metadata);
				}
			});
		}

		for (const std::pair<EntityId, sc::external::services::entitygraph::v1::EntityNodeLabel>& recursePair : recurseOnIds)
		{
			if (recursePair.second == static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(6))
			{
				SendZoneHostsQueryRequest(recursePair.first, false, pContext);
			}
			else if (recursePair.second == static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(2))
			{
				SendStreamingGroupQueryRequest(recursePair.first, pContext);
			}
		}

		if (externalRoots.empty() && !bExcludeRoot)
		{
			const std::unordered_map<
				EntityId,
				CigPODWeakPtr<CReplicatedEntity>,
				std::hash<EntityId>,
				std::equal_to<EntityId>,
				TempAllocator<std::pair<const EntityId, CigPODWeakPtr<CReplicatedEntity>>>>::const_iterator rootIt = processor.m_repEntMap.find(queryRoot);
			if (rootIt != processor.m_repEntMap.end() && rootIt->second.IsValid())
			{
				const CigPODWeakPtr<CReplicatedEntity> pRootRepEnt = rootIt->second;
				targetQueue.Push([pContext, pRootRepEnt, metadata]() mutable
				{
					if (pContext->m_streamingGroupCallback)
					{
						pContext->m_streamingGroupCallback(pRootRepEnt, metadata);
					}
				});
			}
		}

		targetQueue.Push([this, pContext]()
		{
			const CTimeValue elapsed = gEnv->pTimer->GetAsyncTime() - pContext->m_startTime;
			m_stats.OnQueryResult(elapsed);
			if (pContext->m_endCallback)
			{
				pContext->m_endCallback(pContext->m_code);
			}
		});
	}

	if (bPushedTrace)
	{
		STraceScope::Pop();
	}
}

void CEntityGraphService::FlushCompletedRequests()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	m_completeRequestQueue.Flush();
}

bool CEntityGraphService::HasActivationListener()
{
	return m_unstowSubscription.IsSubscribed();
}

void CEntityGraphService::ListenForActivation(CigFunction<void(EntityId, const SInventoryId&)>&& callback)
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::UnstowNotificationContext> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/commands/Activate/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	std::shared_ptr<CigFunction<void(EntityId, const SInventoryId&)>> pSharedCallback =
		std::make_shared<CigFunction<void(EntityId, const SInventoryId&)>>(std::move(callback));

	subscription.onMessage = [pSharedCallback](
		unsigned int,
		const sc::external::services::entitygraph::v1::UnstowNotificationContext& unstowContext,
		const std::vector<SPushSystemNotificationTopic>& topics)
	{
		if (topics.size() >= 2 && std::strcmp(topics[1].topic.c_str(), gEnv->GetShardId()) != 0)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(131), static_cast<ETraceTag>(185) },
				"ListenForActivationWrongShard",
				"Activation from another shard received. This should never happen! ExpectedShardId={$$} CurrentShardId={$$}",
				STraceScope::GetTraceId(),
				cigTraceFld_text<cigTraceFldDef_ShardId>(topics[1].topic.c_str()),
				cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()));
			return;
		}

		for (int i = 0; i < unstowContext.entities_size(); ++i)
		{
			const EntityId entityId(unstowContext.entities(i).entity_id());
			const SInventoryId holderId = SInventoryId::FromString(unstowContext.holder_id().c_str());

			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(131), static_cast<ETraceTag>(185) },
				"PushNotificationOfEntityActivation",
				"Activate request received. EntityId={$$}",
				STraceScope::GetTraceId(),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));

			(*pSharedCallback)(entityId, holderId);
		}
	};

	m_unstowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::UnstowNotificationContext>(subscription);
}

void CEntityGraphService::StowBatchBegin(uint32_t batchId)
{
	const STraceId zeroTrace;
	const STraceId currentTrace = STraceScope::GetTraceId();
	const bool bPushedTrace = std::memcmp(&currentTrace, &zeroTrace, sizeof(STraceId)) == 0;
	if (bPushedTrace)
	{
		STraceScope::Push(STraceScope::GenerateTraceId());
	}

	SStowBuryBatch<SEntityGraphServiceRequest_Stow> newBatch;
	newBatch.traceId = STraceScope::GetTraceId();
	const std::pair<std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator, bool> result =
		m_stowBatches.emplace(batchId, std::move(newBatch));
	CRY_ASSERT_MESSAGE(result.second, "Duplicated stow batch id %u", batchId);

	if (bPushedTrace)
	{
		STraceScope::Pop();
	}
}

void CEntityGraphService::StowBatchBeginStow(uint32_t batchId)
{
	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Invalid stow batch id %u", batchId);

	it->second.batch.m_requests.emplace_back();
	it->second.currentRequest = &it->second.batch.m_requests.back();
}

void CEntityGraphService::StowBatchPrepare(
	uint32_t batchId,
	EntityId rootEntityId,
	CigPODWeakPtr<const CReplicatedEntityView> pRepEntView)
{
	if (!pRepEntView.IsValid())
	{
		return;
	}

	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Invalid stow batch id %u", batchId);
	CRY_ASSERT_MESSAGE(it->second.currentRequest != nullptr, "StowBatchPrepare called without active StowBatchBeginStow");

	sc::external::services::entitygraph::v1::StowCommand* pStowCmd =
		it->second.currentRequest->m_preparedRequest.mutable_body()->mutable_stow();
	sc::external::services::entitygraph::v1::StowCommand_Body* pStowBody =
		pStowCmd->stow_size() != 0 ? pStowCmd->mutable_stow(0) : pStowCmd->add_stow();
	SyncCommandForEntity(
		pStowBody->add_syncs(),
		CigPODWeakPtr<CReplicatedEntityView>(const_cast<CReplicatedEntityView*>(pRepEntView.Get())),
		rootEntityId);
}

void CEntityGraphService::StowBatchEndStow(
	uint32_t batchId,
	EntityId rootEntityId,
	const SStowRequest& stowRequest)
{
	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Invalid stow batch id %u", batchId);
	CRY_ASSERT_MESSAGE(it->second.currentRequest != nullptr, "StowBatchEndStow called without active StowBatchBeginStow");

	SEntityGraphServiceRequest_Stow& stowEntry = *it->second.currentRequest;
	stowEntry.m_rootEntityId = rootEntityId;
	stowEntry.m_stowParams = stowRequest;

	it->second.currentRequest = nullptr;
}

void CEntityGraphService::StowBatchEnd(uint32_t batchId)
{
	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Invalid stow batch id %u", batchId);

	_InterlockedExchangeAdd(
		reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingStows),
		static_cast<int>(it->second.batch.m_requests.size()));

	STransmutationBatch<SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>> batchEntry;
	batchEntry.m_request = std::move(it->second.batch);
	batchEntry.m_traceId = it->second.traceId;
	m_completeStows.push_back(std::move(batchEntry));

	m_stowBatches.erase(it);
}

void CEntityGraphService::Bury(
	CigPODWeakPtr<const CReplicatedEntity> pRootRepEnt,
	const eastl::span<CigPODWeakPtr<const CReplicatedEntity>>& entitiesToBury)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	if (!pRootRepEnt.IsValid())
	{
		return;
	}

	SEntityGraphServiceRequest_Bury buryReq;
	buryReq.m_traceId = STraceScope::GetTraceId();
	buryReq.m_rootEntityId = pRootRepEnt->GetEntityId();

	buryReq.m_entityIdsToBury.reserve(entitiesToBury.size());
	for (const CigPODWeakPtr<const CReplicatedEntity>& pEntity : entitiesToBury)
	{
		if (pEntity.IsValid())
		{
			buryReq.m_entityIdsToBury.push_back(pEntity->GetEntityId());
		}
	}

	_InterlockedIncrement(reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingBuries));
	m_completeBuries.push_back(std::move(buryReq));
}

void CEntityGraphService::PushStowCompleteNotification(
	EntityId entityId,
	const SStowRequest& stowRequest,
	const CigError& status)
{
	sc::external::services::entitygraph::v1::StowCompleteNotification notification;
	notification.set_entity_id(entityId.m_value);
	notification.set_target_inventory_id(stowRequest.inventoryId.ToString().c_str());
	notification.mutable_status()->set_code(status.m_status.error_code());
	notification.mutable_status()->set_message(status.m_status.error_message());

	CryStackStringT<char, 512> topic;
	topic.Format("replication/notifications/StowComplete/%llu", static_cast<unsigned long long>(entityId.m_value));

	gEnv->pCIGServices->GetExternal()->GetPushSystem()->Push(
		topic.c_str(),
		notification,
		ePushSubscriptionScope_Shard);
}

void CEntityGraphService::ListenForCrossShardStows(CigFunction<void(EntityId)>&& callback)
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::CrossShardStowNotification> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/commands/CrossShardStow/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	std::shared_ptr<CigFunction<void(EntityId)>> pSharedCallback =
		std::make_shared<CigFunction<void(EntityId)>>(std::move(callback));

	subscription.onMessage = [pSharedCallback](
		unsigned int,
		const sc::external::services::entitygraph::v1::CrossShardStowNotification& notification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		(*pSharedCallback)(EntityId(notification.entity_id()));
	};

	m_crossShardStowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::CrossShardStowNotification>(subscription);
}

void CEntityGraphService::ListenForForeignStows(CigFixedSizeFunction<8, 0, void(const eastl::span<EntityId>&)>&& callback)
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::ForeignStowNotification> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/commands/ForeignStow/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	std::shared_ptr<CigFixedSizeFunction<8, 0, void(const eastl::span<EntityId>&)>> pSharedCallback =
		std::make_shared<CigFixedSizeFunction<8, 0, void(const eastl::span<EntityId>&)>>(std::move(callback));

	subscription.onMessage = [pSharedCallback](
		unsigned int,
		const sc::external::services::entitygraph::v1::ForeignStowNotification& notification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		eastl::vector<EntityId> entityIds;
		entityIds.reserve(static_cast<size_t>(notification.entity_ids_size()));
		for (int i = 0; i < notification.entity_ids_size(); ++i)
		{
			entityIds.push_back(EntityId(notification.entity_ids(i)));
		}
		(*pSharedCallback)(eastl::span<EntityId>(entityIds.data(), entityIds.size()));
	};

	m_foreignStowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::ForeignStowNotification>(subscription);
}

void CEntityGraphService::ListenForEntityOwnershipChanges(
	CigFixedSizeFunction<8, 0, void(EntityId, const SReplicatedOwnership&)>&& callback)
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::OwnershipChangeNotification> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/notifications/OwnershipChange/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	std::shared_ptr<CigFixedSizeFunction<8, 0, void(EntityId, const SReplicatedOwnership&)>> pSharedCallback =
		std::make_shared<CigFixedSizeFunction<8, 0, void(EntityId, const SReplicatedOwnership&)>>(std::move(callback));

	subscription.onMessage = [pSharedCallback](
		unsigned int,
		const sc::external::services::entitygraph::v1::OwnershipChangeNotification& notification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		SReplicatedOwnership ownership;
		ownership.m_ownerId = EntityId(notification.owner_id());
		ownership.m_lastStatusChangeTime = CTimeValue(static_cast<int64_t>(notification.ownership_timestamp()));
		ownership.m_status = static_cast<EItemOwnershipStatus>(notification.ownership_status());
		(*pSharedCallback)(EntityId(notification.entity_id()), ownership);
	};

	m_entityOwnershipChangeSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::OwnershipChangeNotification>(subscription);
}

void CEntityGraphService::ProcessPendingStowsAndBuries()
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	STransmutationBatch<SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>> stowBatch;
	while (m_completeStows.try_pop_front(stowBatch))
	{
		const STraceId zeroTrace;
		const bool bPushedTrace = std::memcmp(&stowBatch.m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
		if (bPushedTrace)
		{
			STraceScope::Push(stowBatch.m_traceId);
		}

		SendAsyncRequest(
			std::move(stowBatch.m_request),
			&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncStow);

		if (bPushedTrace)
		{
			STraceScope::Pop();
		}
	}

	SEntityGraphServiceRequest_Bury buryReq;
	while (m_completeBuries.try_pop_front(buryReq))
	{
		const STraceId zeroTrace;
		const bool bPushedTrace = std::memcmp(&buryReq.m_traceId, &zeroTrace, sizeof(STraceId)) != 0;
		if (bPushedTrace)
		{
			STraceScope::Push(buryReq.m_traceId);
		}

		sc::internal::services::entitygraph::v1::BuryRequest protoBury;
		sc::external::services::entitygraph::v1::TransMutationArguments* pArgs = protoBury.mutable_arguments();
		CryGUID commandUuid;
		gEnv->pSystem->GenerateUUID(commandUuid);
		pArgs->set_id(CryGUID::Destruct(commandUuid).c_str());
		pArgs->set_queueing(sc::external::services::entitygraph::v1::QUEUEING_TYPE_ASYNC);
		if (CNetCVars::Get().net_entity_graph_bury_use_partitioning_key != 0)
		{
			pArgs->set_partitioning_key(std::to_string(buryReq.m_rootEntityId.m_value));
		}
		const CTimeValue expiryTime = gEnv->pTimer->GetPosixTimeRaw() + CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_stow_bury_expiry);
		pArgs->set_expiry(static_cast<uint64_t>(expiryTime.GetMilliSecondsAsInt64()));

		for (const EntityId& buryId : buryReq.m_entityIdsToBury)
		{
			protoBury.add_entity_ids(buryId.m_value);
		}

		RpcDesc<sc::internal::services::entitygraph::v1::BuryResponse, sc::internal::services::entitygraph::v1::BuryRequest> desc;
		desc.deadline = static_cast<unsigned int>(CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_stow_bury_deadline).GetMilliSecondsAsInt64());
		desc.retries = CNetCVars::Get().net_entity_graph_bury_retries;
		desc.subsystem = PROFILE_NETWORK;
		desc.onReply = [this, rootEntityId = buryReq.m_rootEntityId](
			SCallResponseReaderContext<sc::internal::services::entitygraph::v1::BuryResponse, sc::internal::services::entitygraph::v1::BuryRequest>*)
		{
			_InterlockedDecrement(reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingBuries));
		};
		desc.onCanceled = [this, rootEntityId = buryReq.m_rootEntityId](
			SCallResponseReaderContext<sc::internal::services::entitygraph::v1::BuryResponse, sc::internal::services::entitygraph::v1::BuryRequest>*)
		{
			_InterlockedDecrement(reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingBuries));
			if (m_view != nullptr)
			{
				m_view->PullActivatedSubTree(rootEntityId, SInventoryId::INVALID);
			}
		};

		m_client->CreateRpc(
			protoBury,
			&sc::internal::services::entitygraph::v1::EntityGraphService::Stub::PrepareAsyncBury,
			std::move(desc));

		if (bPushedTrace)
		{
			STraceScope::Pop();
		}
	}
}

template <typename TRequest, typename TPrepareFunc>
void CEntityGraphService::SendAsyncRequest(TRequest&& entityGraphRequest, TPrepareFunc pPrepareFunc)
{
	std::shared_ptr<TRequest> pRequestState = std::make_shared<TRequest>(std::forward<TRequest>(entityGraphRequest));

	RpcDesc<sc::internal::services::entitygraph::v1::StowResponse, sc::internal::services::entitygraph::v1::StowRequest> desc;
	desc.deadline = static_cast<unsigned int>(CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_stow_bury_deadline).GetMilliSecondsAsInt64());
	desc.retries = CNetCVars::Get().net_entity_graph_stow_retries;
	desc.subsystem = PROFILE_NETWORK;
	desc.onReply = [this, pRequestState](
		SCallResponseReaderContext<sc::internal::services::entitygraph::v1::StowResponse, sc::internal::services::entitygraph::v1::StowRequest>* pContext)
	{
		if (pContext == nullptr)
		{
			return;
		}
		pRequestState->Complete(*this, sc::internal::services::entitygraph::v1::StowResponse(pContext->reply), true, CigError());
	};
	desc.onCanceled = [this, pRequestState](
		SCallResponseReaderContext<sc::internal::services::entitygraph::v1::StowResponse, sc::internal::services::entitygraph::v1::StowRequest>* pContext)
	{
		const CigError err(pContext != nullptr ? pContext->status : grpc::Status::CANCELLED);
		pRequestState->Complete(*this, sc::internal::services::entitygraph::v1::StowResponse(), false, err);
	};

	sc::internal::services::entitygraph::v1::StowRequest protoReq;
	pRequestState->Generate(protoReq);
	m_client->CreateRpc(protoReq, pPrepareFunc, std::move(desc));
}

template void CEntityGraphService::SendAsyncRequest<
	SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>,
	std::unique_ptr<grpc::ClientAsyncResponseReader<sc::internal::services::entitygraph::v1::StowResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::StowRequest&, grpc::CompletionQueue*)>(
	SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>&&,
	std::unique_ptr<grpc::ClientAsyncResponseReader<sc::internal::services::entitygraph::v1::StowResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::StowRequest&, grpc::CompletionQueue*));

template <typename TQuery, typename TPrepareFunc>
void CEntityGraphService::SendAsyncStreamingRequest(TQuery&& entityGraphRequest, TPrepareFunc pPrepareFunc)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	std::shared_ptr<TQuery> pQuery = std::make_shared<TQuery>(std::forward<TQuery>(entityGraphRequest));
	std::shared_ptr<CTimeValue> pLastPartTime = std::make_shared<CTimeValue>(gEnv->pTimer->GetAsyncTime());

	m_nActiveGrpcQueries.fetch_add(1, std::memory_order_relaxed);
	m_stats.OnQuerySend(pQuery->m_pQueryContext->m_queryType);

	ServerStreamDesc<
		sc::internal::services::entitygraph::v1::EntityQueryStreamResponse,
		sc::internal::services::entitygraph::v1::EntityQueryStreamRequest> desc;
	desc.deadline = static_cast<unsigned int>(pQuery->m_deadline.GetMilliSecondsAsInt64());
	desc.retries = CNetCVars::Get().net_entity_graph_query_retries;
	desc.subsystem = PROFILE_NETWORK;
	desc.onMessage = [this, pQuery, pLastPartTime](
		SStreamResponseReaderContext<
			sc::internal::services::entitygraph::v1::EntityQueryStreamResponse,
			sc::internal::services::entitygraph::v1::EntityQueryStreamRequest>* pContext)
	{
		if (pContext == nullptr)
		{
			return;
		}

		const CTimeValue now = gEnv->pTimer->GetAsyncTime();
		const CTimeValue timeSinceLastPart = now - *pLastPartTime;
		*pLastPartTime = now;

		++pQuery->m_pSubContext->m_queryParts;
		const uint32_t partNodes = static_cast<uint32_t>(pContext->reply.body().results().nodes_size());
		m_stats.OnQueryResponse(pQuery->m_pQueryContext->m_queryType, partNodes, timeSinceLastPart);

		sc::external::services::entitygraph::v1::QueryResults* pDstResults = pQuery->m_pMergedResponse->mutable_body()->mutable_results();
		const sc::external::services::entitygraph::v1::QueryResults& srcResults = pContext->reply.body().results();
		for (int i = 0; i < srcResults.nodes_size(); ++i)
		{
			*pDstResults->add_nodes() = srcResults.nodes(i);
		}
		for (int i = 0; i < srcResults.edges_size(); ++i)
		{
			*pDstResults->add_edges() = srcResults.edges(i);
		}
		for (int i = 0; i < srcResults.snapshots_size(); ++i)
		{
			*pDstResults->add_snapshots() = srcResults.snapshots(i);
		}
	};
	desc.onClosed = [this, pQuery](
		SStreamResponseReaderContext<
			sc::internal::services::entitygraph::v1::EntityQueryStreamResponse,
			sc::internal::services::entitygraph::v1::EntityQueryStreamRequest>* pContext)
	{
		m_nActiveGrpcQueries.fetch_sub(1, std::memory_order_relaxed);
		const bool bOk = pContext != nullptr && pContext->status.ok();
		const CigError err(pContext != nullptr ? pContext->status : grpc::Status::CANCELLED);
		pQuery->Complete(*this, std::move(*pQuery->m_pMergedResponse), bOk, err);
	};
	desc.onCanceled = [this, pQuery](
		SStreamResponseReaderContext<
			sc::internal::services::entitygraph::v1::EntityQueryStreamResponse,
			sc::internal::services::entitygraph::v1::EntityQueryStreamRequest>*)
	{
		m_nActiveGrpcQueries.fetch_sub(1, std::memory_order_relaxed);
		pQuery->Complete(
			*this,
			sc::internal::services::entitygraph::v1::EntityQueryStreamResponse(),
			false,
			CigError(grpc::Status::CANCELLED));
	};

	sc::internal::services::entitygraph::v1::EntityQueryStreamRequest protoReq;
	pQuery->Generate(protoReq);
	m_client->CreateServerStream(protoReq, pPrepareFunc, std::move(desc));
}

template void CEntityGraphService::SendAsyncStreamingRequest<
	SEntityGraphServiceQuery_ZoneHosts,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*)>(
	SEntityGraphServiceQuery_ZoneHosts&&,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*));

template void CEntityGraphService::SendAsyncStreamingRequest<
	SEntityGraphServiceQuery_StreamingGroup,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*)>(
	SEntityGraphServiceQuery_StreamingGroup&&,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*));

template void CEntityGraphService::SendAsyncStreamingRequest<
	SEntityGraphServiceQuery_UniverseUnstreamables,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*)>(
	SEntityGraphServiceQuery_UniverseUnstreamables&&,
	std::unique_ptr<grpc::ClientAsyncReader<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>> (sc::internal::services::entitygraph::v1::EntityGraphService::Stub::*)(grpc::ClientContext*, const sc::internal::services::entitygraph::v1::EntityQueryStreamRequest&, grpc::CompletionQueue*));

void CEntityGraphService::ProcessMutationAcknowledgments(
	const CigTemporaryFunction<void(const SQueuedMutationAcknowledgment&)>& callback)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	CryAutoLock<CIGCriticalSection> lock(m_mutationAcknowledgmentQueueLock);
	while (!m_mutationAcknowledgmentQueue.empty())
	{
		const SQueuedMutationAcknowledgment ack = m_mutationAcknowledgmentQueue.front();
		m_mutationAcknowledgmentQueue.pop();
		callback(ack);
	}
}

SEntityGraphServiceStats CEntityGraphService::GetEntityGraphServiceStats() const
{
	return m_egsStats;
}
