#include "StdAfx.h"
#include "EntityGraphService.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <limits>
#include <utility>

#include <CigServices/CigErrorClassification.h>
#include <CigServices/ICIGPushSystem.h>
#include <CigServices/ICIGPushSystemPublisher.h>
#include <CigServices/ICIGServices.h>
#include <CryCore/Assert/CigAssert.h>
#include <CryCore/Error/CigRichError.h>
#include <CryCore/Math/Cry_Math.h>
#include <CryCore/ToolsHelpers/CRC32.h>
#include <CrySystem/IConsole.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/TraceMacros.h>
#include <CryThreading/IJobManager.h>
#include <sc/external/common/command/v1/command.pb.h>
#include <sc/game/shard_sup/v1/shard_sup.pb.h>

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
	, query_variable_filtering(this, "query_variable_filtering", "", false)
	, stow_variable_filtering(this, "stow_variable_filtering", "", false)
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

static sc::external::services::entitygraph::v1::TransMutationPurpose ConvertPurpose(EntityGraph::EPurpose purpose)
{
	switch (static_cast<int>(purpose))
	{
	case 0:
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(0);
	case 1:
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(1);
	case 2:
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(2);
	case 3:
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(3);
	case 4:
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(4);
	default:
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(224), static_cast<ETraceTag>(50) },
			"Unhandled Purpose",
			"Unhandled purpose value: $$",
			STraceScope::GetTraceId(),
			static_cast<int>(purpose));
		return static_cast<sc::external::services::entitygraph::v1::TransMutationPurpose>(0);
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
		"eid:%llu, eseq:%u, mseq:%u",
		static_cast<unsigned long long>(m_entityId.m_value),
		static_cast<unsigned int>(m_entitySequenceNumber.GetValue()),
		static_cast<unsigned int>(m_mutationSequenceNumber.GetValue()));
	formatted.append(" - ");
	formatted.append(CryGUID::Destruct(uuid).c_str());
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
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"QueryResultUnknownEdge",
				"Edge which ends at unknown entity, but does not start or end at query root. StartId={$$} EndId={$$} QueryRoot={$$}",
				STraceScope::GetTraceId(),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(startId),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(endId),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_params->m_queryRoot));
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
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
		"EdgeWithUnknownEntity",
		"Edge which starts at unknown entity found, this should never happen. StartId={$$}",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(startId));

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
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"NodePropertiesInvalidTransform",
			"Invalid transform in node properties for EntityId[$$]",
			STraceScope::GetTraceId(),
			entityId);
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
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
					"NodePropertiesInvalidRadius",
					"Invalid streaming radius in node properties for EntityId[$$]",
					STraceScope::GetTraceId(),
					entityId);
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
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(223), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"Unhandled Attachment Type",
			"Unhandled Attachment Type: %u",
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
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
		CRY_ASSERT(m_mutationSlidingWindow.m_sequenceNext >= m_mutationSlidingWindow.m_sequenceUnsent);
		CRY_ASSERT(m_mutationSlidingWindow.m_sequenceUnsent >= m_mutationSlidingWindow.m_sequenceUnacknowledged);

		const uint32_t unsentCount = m_mutationSlidingWindow.m_sequenceNext.GetValue() - m_mutationSlidingWindow.m_sequenceUnsent.GetValue();
		if (unsentCount != 0)
		{
			const size_t queueIndex = static_cast<size_t>(
				m_mutationSlidingWindow.m_sequenceUnsent.GetValue() - m_mutationSlidingWindow.m_sequenceUnacknowledged.GetValue());
			SMutationSlidingWindow::SQueuedRequest& queuedReq = m_mutationSlidingWindow.m_queue.at(queueIndex);
			if (queuedReq.m_request.has_body() && queuedReq.m_request.body().commands_size() != 0)
			{
				bool bPushedTrace = false;
				const STraceId zeroTrace;
				if (std::memcmp(&queuedReq.m_requestId.m_traceId, &zeroTrace, sizeof(STraceId)) != 0)
				{
					bPushedTrace = true;
					STraceScope::Push(queuedReq.m_requestId.m_traceId);
				}

				writer.Write(sc::internal::services::entitygraph::v1::EntityMutationStreamRequest(queuedReq.m_request));

				const CTimeValue now = gEnv->pTimer->GetAsyncTime();
				const float delaySec = (std::max)(0.0f, static_cast<float>((now - queuedReq.m_asyncTimeAdded).GetSecondsAsDouble()));
				const float blend = std::clamp(CNetCVars::Get().net_entity_graph_write_speed_blend, 0.0f, 1.0f);
				m_mutationSlidingWindow.m_delay = m_mutationSlidingWindow.m_delay * (1.0f - blend) + delaySec * blend;
				++m_mutationSlidingWindow.m_sends;

				if (bPushedTrace)
				{
					STraceScope::Pop();
				}
			}
			else
			{
				queuedReq.m_request.clear_body();
				if (queueIndex == 0)
				{
					++m_mutationSlidingWindow.m_sequenceUnacknowledged;
				}
			}

			++m_mutationSlidingWindow.m_sequenceUnsent;
			CRY_ASSERT(m_mutationSlidingWindow.m_sequenceNext >= m_mutationSlidingWindow.m_sequenceUnsent);
			CRY_ASSERT(m_mutationSlidingWindow.m_sequenceUnsent >= m_mutationSlidingWindow.m_sequenceUnacknowledged);
			if (unsentCount > 1 && m_pStream)
			{
				m_pStream->Awake();
			}
		}
	};
	desc.onMessage = [this](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>* pContext)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		if (pContext == nullptr || !pContext->reply.has_body())
		{
			CryFatalError("A EntityMutationStreamResponse must have a EntityMutationStreamResponseBody");
		}

		const sc::external::services::entitygraph::v1::EntityMutationStreamResponseBody& body = pContext->reply.body();
		if (body.has_metrics())
		{
			m_rateLimiter.ProcessOverloadControlMetrics(body.metrics());
		}

		const STraceId traceId;
		const SRequestId reqId(traceId, body.id().c_str());
		const bool bAckSuccess = body.success() && body.status().code() == 0;

		ESeverity severity = body.success() ? static_cast<ESeverity>(7) : static_cast<ESeverity>(3);
		const ESeverity suggestedSeverity = CigErrorClassification::GetSuggestedSeverity(body.status().code());
		if (suggestedSeverity < severity)
		{
			severity = suggestedSeverity;
		}
		cigTrace(
			severity,
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"MutateEntityResponse",
			"Mutate response for EntityId[$$] Success[$$] CommandId[$$] BodyRichError: $$",
			STraceScope::GetTraceId(),
			reqId.m_entityId,
			cigTraceFld_boolean<cigTraceFldDef_Success>(body.success()),
			cigTraceFld_text<cigTraceFldDef_CommandId>(body.id().c_str()),
			body.status());

		if (reqId.m_entityId != INVALID_ENTITYID)
		{
			CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
			if (reqId.m_mutationSequenceNumber < m_mutationSlidingWindow.m_sequenceUnsent)
			{
				const int32_t ackOffset = static_cast<int32_t>(
					reqId.m_mutationSequenceNumber.GetValue() - m_mutationSlidingWindow.m_sequenceUnacknowledged.GetValue());
				if (ackOffset >= 0)
				{
					m_mutationSlidingWindow.m_queue.at(static_cast<size_t>(ackOffset)).m_request.clear_body();
					CRY_ASSERT(!m_mutationSlidingWindow.m_queue[static_cast<size_t>(ackOffset)].m_request.has_body());

					if (reqId.m_entityId != INVALID_ENTITYID)
					{
						CryAutoLock<CIGCriticalSection> ackLock(m_mutationAcknowledgmentQueueLock);
						SQueuedMutationAcknowledgment ack;
						ack.m_requestId = reqId;
						ack.m_acknowledgeSuccess = bAckSuccess;
						m_mutationAcknowledgmentQueue.push(ack);
					}

					while (m_mutationSlidingWindow.m_sequenceUnacknowledged < m_mutationSlidingWindow.m_sequenceUnsent)
					{
						if (m_mutationSlidingWindow.m_queue.front().m_request.has_body())
						{
							break;
						}
						m_mutationSlidingWindow.m_queue.pop_front();
						++m_mutationSlidingWindow.m_sequenceUnacknowledged;
					}
				}
			}
		}
	};
	desc.onStart = [this](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>* pContext,
		bool bStarted)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		(void)bStarted;
		ESeverity severity = CigErrorClassification::GetSuggestedSeverity(pContext->error.m_status.error_code());
		if (static_cast<int>(severity) > 6)
		{
			severity = static_cast<ESeverity>(6);
		}
		cigTrace(
			severity,
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"MutationStreamStart",
			"Mutation Stream Starting: RichError=$$",
			STraceScope::GetTraceId(),
			pContext->error);

		{
			CryAutoLock<CIGCriticalSection> lock(m_mutationSlidingWindow.m_lock);
			CRY_ASSERT(m_mutationSlidingWindow.m_sequenceNext >= m_mutationSlidingWindow.m_sequenceUnsent);
			CRY_ASSERT(m_mutationSlidingWindow.m_sequenceUnsent >= m_mutationSlidingWindow.m_sequenceUnacknowledged);
			m_mutationSlidingWindow.m_sequenceUnsent = m_mutationSlidingWindow.m_sequenceUnacknowledged;
		}
		pContext->Awake();
	};
	desc.onClosed = [](
		SStreamResponseReaderWriterContext<
			sc::internal::services::entitygraph::v1::EntityMutationStreamResponse,
			sc::internal::services::entitygraph::v1::EntityMutationStreamRequest>* pContext)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		ESeverity severity = CigErrorClassification::GetSuggestedSeverity(pContext->error.m_status.error_code());
		if (static_cast<int>(severity) > 6)
		{
			severity = static_cast<ESeverity>(6);
		}
		cigTrace(
			severity,
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"MutationStreamClosed",
			"Mutation Stream Closed: RichError=$$",
			STraceScope::GetTraceId(),
			pContext->error);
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
	SPushMessageSubscription<sc::external::common::command::v1::CommandResponseBody> subscription;
	SPushSystemTopic topic;
	topic.topic = "replication/commands/Attach/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;
	subscription.onMessage = [this](
		unsigned int,
		const sc::external::common::command::v1::CommandResponseBody& body,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		const SRequestId requestId(STraceScope::GetTraceId(), body.id().c_str());
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"MutateEntityNotification",
			"Received Push Notification for Entity[$$] CommandId[$$]",
			STraceScope::GetTraceId(),
			requestId.m_entityId,
			cigTraceFld_text<cigTraceFldDef_CommandId>(body.id().c_str()));

		if (body.status().code() == 0)
		{
			CryAutoLock<CIGCriticalSection> lock(m_inflightTrackedUpdatesLock);
			const std::unordered_map<EntityId, SResendableRequest>::iterator it = m_inflightTrackedUpdates.find(requestId.m_entityId);
			if (it != m_inflightTrackedUpdates.end() && it->second.m_requestId.m_entitySequenceNumber <= requestId.m_entitySequenceNumber)
			{
				cigTrace(
					static_cast<ESeverity>(7),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
					"MutateEntityNotificationRemoveTracked",
					"Removing tracked update for successfully completed request. EntityId[$$] CommandId[$$]",
					STraceScope::GetTraceId(),
					requestId.m_entityId,
					cigTraceFld_text<cigTraceFldDef_CommandId>(body.id().c_str()));
				m_inflightTrackedUpdates.erase(it);
			}
		}
	};

	m_hierarchySubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::common::command::v1::CommandResponseBody>(subscription);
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
	if (bQueueFull || it == m_inflightTrackedUpdates.end() || it->second.m_requestId.m_entitySequenceNumber < requestId.m_entitySequenceNumber)
	{
		bool bPushedTrace = false;
		const STraceId zeroTrace;
		if (std::memcmp(&requestId.m_traceId, &zeroTrace, sizeof(STraceId)) != 0)
		{
			bPushedTrace = true;
			STraceScope::Push(requestId.m_traceId);
		}

		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
			"Track Hierarchy Update",
			"Adding hierarchy update to inflight update tracking. EntityId[$$] Sequence[$$] CommandId[$$]",
			STraceScope::GetTraceId(),
			requestId.m_entityId,
			cigTraceFld_ulong<cigTraceFldDef_SequenceId>(requestId.m_mutationSequenceNumber.GetValue()),
			cigTraceFld_text<cigTraceFldDef_CommandId>(requestId.ToString().c_str()));

		SResendableRequest resendReq;
		resendReq.m_requestId = requestId;
		resendReq.m_dirtyFlags = dirtyFlags;
		resendReq.m_pRepEntView = pRepEntView;
		m_inflightTrackedUpdates.insert_or_assign(requestId.m_entityId, resendReq);

		if (bPushedTrace)
		{
			STraceScope::Pop();
		}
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
						static_cast<ESeverity>(5),
						{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(109) },
						"Mutate Entity Expired Resend",
						"Entity that is the subject of a tracked mutate has been removed before the mutate was comitted. Ignoring... eid:$$ eseq:$$ mseq:$$",
						STraceScope::GetTraceId(),
						cigTraceFld_entityId<cigTraceFldDef_EntityId>(it->second.m_requestId.m_entityId),
						cigTraceFld_ulong<cigTraceFldDef_SequenceId>(it->second.m_requestId.m_entitySequenceNumber.GetValue()),
						cigTraceFld_ulong<cigTraceFldDef_SequenceId>(it->second.m_requestId.m_mutationSequenceNumber.GetValue()));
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
	sc::external::common::command::v1::NotifyDestination* pNotifyDest = pNotificationBehavior->add_destinations();
	sc::external::services::push::v1::PushDestination* pPushDest = pNotifyDest->mutable_push();

	CryStackStringT<char, 512> addressStr;
	addressStr.Format("address:service_id:%s", gEnv->pSystem->GetLocalSession());
	*pPushDest->add_addresses() = addressStr.c_str();

	CryStackStringT<char, 512> topicStr;
	topicStr.Format("shard/%s/replication/commands/Attach/%llu", gEnv->GetShardId(), static_cast<unsigned long long>(entityId.m_value));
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
	const uint32_t remainingQueueBudget = (numUnsent < maxAllowedQueued) ? (maxAllowedQueued - numUnsent) : 0u;
	const uint32_t entitiesToSend = std::min(maxMutations, remainingQueueBudget);
	const float estimatedQueueLatencySeconds = (targetRate > 0.0001f)
		? (static_cast<float>(numUnsent) / targetRate)
		: (static_cast<float>(numUnsent) * 1000.0f);

	if (CNetCVars::Get().net_entity_graph_write_debug > 1)
	{
		CryLogAlways(
			"RateLimit: %f | SendRate: %f | EntitiesToSend: %u | DirtySize: %u | WriteQueueSize: %u | EstimatedQueueLatencySeconds: %f | ConsumerLag: %u",
			targetRate,
			achievedRate,
			entitiesToSend,
			maxMutations,
			numUnsent,
			estimatedQueueLatencySeconds,
			m_rateLimiter.GetCachedConsumerLag());
	}

	static cig_trace::details::SFrequencyContext perfFrequencyContext;
	if (cig_trace::details::getFrequencyContext(perfFrequencyContext, CTimeValue::FromSeconds(15.0f)))
	{
		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(5) },
			"EntityGraph Write Performance",
			"RateLimit $$/s, SendRate $$/s, DirtySize $$, WriteQueueSize $$, EstimatedQueueLatencySeconds $$, ConsumerLag $$",
			cigTraceFld_float<cigTraceFldDef_Float>(targetRate, "RateLimit"),
			cigTraceFld_float<cigTraceFldDef_Float>(achievedRate, "SendRate"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(maxMutations, "DirtySize"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(numUnsent, "WriteQueueSize"),
			cigTraceFld_float<cigTraceFldDef_Float>(estimatedQueueLatencySeconds, "EstimatedQueueLatencySeconds"),
			cigTraceFld_ulong<cigTraceFldDef_UInt>(m_rateLimiter.GetCachedConsumerLag(), "ConsumerLag"));
	}

	return entitiesToSend;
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

	for (eastl::vector<SBackgroundWorkState>::iterator it = m_queryResponseQueue.m_runningJobStates.begin(); it != m_queryResponseQueue.m_runningJobStates.end();)
	{
		if (it->m_pWorkItem == nullptr || !gEnv->pJobManager->IsBackgroundJobRunning(it->m_pWorkItem, it->m_nSalt))
		{
			it = m_queryResponseQueue.m_runningJobStates.erase(it);
		}
		else
		{
			++it;
		}
	}

	const uint32_t maxQueryWorkers = static_cast<uint32_t>(CNetCVars::Get().net_entity_graph_query_parallel_processing_queue_count);
	if (m_queryResponseQueue.m_runningJobStates.size() < maxQueryWorkers)
	{
		const size_t queueSize = m_queryResponseQueue.GetSize();
		const uint32_t nodeCount = m_queryResponseQueue.m_nodeCount.load(std::memory_order_relaxed);
		const uint32_t kickMultiplier = static_cast<uint32_t>(CNetCVars::Get().net_entity_graph_query_parallel_processing_kick_multiplier);
		size_t workersToSpawn = (kickMultiplier > 0 && maxQueryWorkers > 0)
			? static_cast<size_t>(nodeCount / (kickMultiplier * maxQueryWorkers))
			: 0u;
		if (queueSize < workersToSpawn)
		{
			workersToSpawn = queueSize;
		}
		if (workersToSpawn == 0u)
		{
			workersToSpawn = m_queryResponseQueue.m_runningJobStates.empty() ? 1u : 0u;
		}
		if (maxQueryWorkers - m_queryResponseQueue.m_runningJobStates.size() < workersToSpawn)
		{
			workersToSpawn = maxQueryWorkers - m_queryResponseQueue.m_runningJobStates.size();
		}

		for (size_t i = 0; i < workersToSpawn; ++i)
		{
			m_queryResponseQueue.m_runningJobStates.emplace_back();
			SBackgroundJob job;
			job.pWaitState = &m_queryResponseQueue.m_runningJobStates.back();
			job.eSubSystem = static_cast<EProfiledSubsystem>(120);
			job.sJobName = "EG Response Processor";
			job.ePriority = static_cast<JobManager::EPriority>(3);
			job.bRunAsBackgroundJob = true;
			static SBackgroundJobRefillQueue* s_refillQueue = nullptr;
			if (s_refillQueue == nullptr)
			{
				gEnv->pJobManager->RegisterRefillQueue(&s_refillQueue);
			}
			job.pFunctor.pRefillQueue = s_refillQueue;
			job.pFunctor.pFunctor = [this]()
			{
				RunResponseQueueProcessor();
			};
			gEnv->pJobManager->SubmitBackgroundWork(&job);
		}

		CRY_ASSERT(m_queryResponseQueue.m_runningJobStates.size() <= maxQueryWorkers);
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
	{
		CIG_PROFILE_SCOPE("Process Variables");
		CIG_PROFILE_TAG("Snapshot Count", results.snapshots_size());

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
	}
	const CTimeValue snapshotDuration = gEnv->pTimer->GetAsyncTime() - snapshotStart;

	SQueryMetadata metadata;

	const CTimeValue nodeStart = gEnv->pTimer->GetAsyncTime();
	{
		CIG_PROFILE_SCOPE("Process Nodes");
		CIG_PROFILE_TAG("Node Count", results.nodes_size());

		for (int i = 0; i < results.nodes_size(); ++i)
		{
			processor.ProcessNode(
				results.nodes(i),
				pResponse->m_allocationBlock,
				pResponse->m_params.m_queryRoot,
				metadata);
		}
	}
	const CTimeValue nodeDuration = gEnv->pTimer->GetAsyncTime() - nodeStart;

	const CTimeValue edgeStart = gEnv->pTimer->GetAsyncTime();
	bool bEdgesOk = true;
	{
		CIG_PROFILE_SCOPE("Process Edges");
		CIG_PROFILE_TAG("Edge Count", results.edges_size());

		if (results.edges_size() == 0)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"EG Query Result No Edges",
				"No edges included in entity graph response, at least one edge is required to identify where in the herarchy the parent should attach. QueryRootId[$$]",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(pResponse->m_params.m_queryRoot));
		}

		for (int i = 0; i < results.edges_size(); ++i)
		{
			if (!processor.ProcessEdge(results.edges(i), pResponse->m_pQueryContext))
			{
				bEdgesOk = false;
				break;
			}
		}
	}
	const CTimeValue edgeDuration = gEnv->pTimer->GetAsyncTime() - edgeStart;

	if (!processor.m_processedSnapshots.empty())
	{
		cigTrace(
			static_cast<ESeverity>(3),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"Extra Snapshot",
			"Received snapshot for entity that is not included in the response. This should never happen, but the data should still be in a consistent state, continuing will skip this entity... UnusedSnapshots[$$]",
			processor.m_processedSnapshots.size());
	}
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
		{
			CIG_PROFILE_SCOPE("Queue Streaming Groups");
			CIG_PROFILE_TAG("Streaming Group Count", static_cast<int>(externalRoots.size()));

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
		}

		{
			CIG_PROFILE_SCOPE("Send Recursive Requests");
			CIG_PROFILE_TAG("Streaming Group Count", static_cast<int>(recurseOnIds.size()));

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
				else
				{
					CryFatalError("Unexpected recursion label");
				}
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
	CTimeValue timeout;
	timeout.SetSeconds(CNetCVars::Get().net_entity_graph_query_response_processing_max_seconds);
	m_completeRequestQueue.FlushWithTimeout(timeout);
}

bool CEntityGraphService::HasActivationListener()
{
	return m_unstowSubscription.IsSubscribed();
}

void CEntityGraphService::ListenForActivation(CigFunction<void(EntityId, const SInventoryId&)>&& callback)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
	SPushMessageSubscription<sc::internal::services::entitygraph::v1::ActivationNotification> subscription;
	SPushSystemTopic topic;
	topic.topic = "entity_graph/commands/Activate/#";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	subscription.onMessage = [callback = std::move(callback)](
		unsigned int,
		const sc::internal::services::entitygraph::v1::ActivationNotification& activationNotification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		if (std::strcmp(activationNotification.shard_id().c_str(), gEnv->GetShardId()) != 0)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(131), static_cast<ETraceTag>(185) },
				"ListenForActivationWrongShard",
				"Activation from another shard received. This should never happen! ExpectedShardId={$$} CurrentShardId={$$}",
				STraceScope::GetTraceId(),
				cigTraceFld_text<cigTraceFldDef_ShardId>(gEnv->GetShardId()),
				cigTraceFld_text<cigTraceFldDef_ShardId>(activationNotification.shard_id().c_str()));
			return;
		}

		SInventoryId inventoryId = SInventoryId::INVALID;
		sc::external::services::entitygraph::v1::UnstowNotificationContext unstowContext;
		if (activationNotification.has_context() && activationNotification.context().UnpackTo(&unstowContext))
		{
			inventoryId = SInventoryId::FromString(unstowContext.from_inventory_id().c_str());
		}

		for (uint64_t rawEntityId : activationNotification.entities())
		{
			const EntityId entityId(rawEntityId);
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(131), static_cast<ETraceTag>(185) },
				"PushNotificationOfEntityActivation",
				"Activate request received. EntityId={$$}",
				STraceScope::GetTraceId(),
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId));

			callback(entityId, inventoryId);
		}
	};

	m_unstowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::internal::services::entitygraph::v1::ActivationNotification>(subscription);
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
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Stow batch %u is not found", batchId);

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
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Stow batch %u is not found", batchId);
	if (it != m_stowBatches.end())
	{
		const uint32_t flags = pRepEntView->GetReplicatedEntity().IsValid() ? pRepEntView->GetReplicatedEntity()->GetFlags() : 0u;
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
			"StowAggregatePrepare",
			"Prepare Stow for Aggregate [$$]. Entity [$$]. className[$$] batchId[$$] flags[$$]",
			STraceScope::GetTraceId(),
			rootEntityId,
			pRepEntView->GetEntityId(),
			pRepEntView->GetEntityClassName(),
			batchId,
			cigTraceFld_ulong<cigTraceFldDef_UInt>("Flags", flags),
			it->second.traceId);

		if (it->second.currentRequest != nullptr)
		{
			sc::external::services::entitygraph::v1::StowCommand* pStowCmd =
				it->second.currentRequest->m_preparedRequest.mutable_body()->mutable_stow();
			sc::external::services::entitygraph::v1::StowCommand_Body* pStowBody =
				pStowCmd->stow_size() != 0 ? pStowCmd->mutable_stow(0) : pStowCmd->add_stow();
			pStowBody->add_geids(pRepEntView->GetEntityId().m_value);
			SyncCommandForEntity(
				pStowBody->mutable_sync(),
				CigPODWeakPtr<CReplicatedEntityView>(const_cast<CReplicatedEntityView*>(pRepEntView.Get())),
				rootEntityId);
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
				"Stow Batch Prepare No Request",
				"StowBatchPrepare can only be called after StowBatchBeginStow. EntityId[$$] BatchId[$$]",
				STraceScope::GetTraceId(),
				rootEntityId,
				batchId);
		}
	}
}

void CEntityGraphService::StowBatchEndStow(
	uint32_t batchId,
	EntityId rootEntityId,
	const SStowRequest& stowRequest)
{
	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Stow batch %u is not found", batchId);
	if (it != m_stowBatches.end())
	{
		bool bPushedTrace = false;
		const STraceId zeroTrace;
		if (std::memcmp(&it->second.traceId, &zeroTrace, sizeof(STraceId)) != 0)
		{
			bPushedTrace = true;
			STraceScope::Push(it->second.traceId);
		}

		if (it->second.currentRequest == nullptr)
		{
			cigTrace(
				static_cast<ESeverity>(3),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
				"Stow Batch End Stow No Request",
				"StowBatchEndStow can only be called after StowBatchBeginStow. EntityId[$$] BatchId[$$]",
				STraceScope::GetTraceId(),
				rootEntityId,
				batchId);
		}
		else
		{
			const SRequestId requestId(it->second.traceId, rootEntityId, CSequenceNumber<uint32_t>(0), CSequenceNumber<uint32_t>(0));
			SEntityGraphServiceRequest_Stow& stowEntry = *it->second.currentRequest;
			stowEntry.m_rootEntityId = rootEntityId;

			sc::external::services::entitygraph::v1::StowRequestBody* pBody = stowEntry.m_preparedRequest.mutable_body();
			pBody->set_from_shard_id(stowRequest.shardId.c_str());

			sc::external::services::entitygraph::v1::TransMutationArguments* pArgs = pBody->mutable_arguments();
			pArgs->set_id(requestId.ToString());
			*pArgs->add_affected_inventories() = stowRequest.inventoryId.ToString().c_str();
			pArgs->set_purpose(ConvertPurpose(stowRequest.purpose));

			it->second.currentRequest = nullptr;

			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
				"Stow Batch End Stow",
				"Added Stow for Aggregate $$. batchId[$$]",
				STraceScope::GetTraceId(),
				rootEntityId,
				batchId);

			if (!stowRequest.shardId.empty())
			{
				sc::external::services::push::v1::PushDestination* pPushDest =
					pArgs->mutable_notifications()->add_destinations()->mutable_push();
				*pPushDest->add_addresses() = "address:service_id:*";

				cigTrace(
					static_cast<ESeverity>(5),
					{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
					"Cross Shard Stow Request",
					"Add cross shard stow push notification. EntityId[$$] CommandId[$$]",
					STraceScope::GetTraceId(),
					requestId.m_entityId,
					cigTraceFld_text<cigTraceFldDef_CommandId>(pArgs->id().c_str()));

				CryStackStringT<char, 512> topic;
				topic.Format("%s/cross-shard-stow", stowRequest.shardId.c_str());
				*pPushDest->add_topics() = topic.c_str();
			}

			stowEntry.m_stowParams = stowRequest;
		}

		if (bPushedTrace)
		{
			STraceScope::Pop();
		}
	}
}

void CEntityGraphService::StowBatchEnd(uint32_t batchId)
{
	const std::unordered_map<uint32_t, SStowBuryBatch<SEntityGraphServiceRequest_Stow>>::iterator it = m_stowBatches.find(batchId);
	CRY_ASSERT_MESSAGE(it != m_stowBatches.end(), "Stow batch %u is not found", batchId);
	if (it != m_stowBatches.end())
	{
		STransmutationBatch<SEntityGraphServiceRequest_Batched<SEntityGraphServiceRequest_Stow>> batchEntry;
		batchEntry.m_request = std::move(it->second.batch);
		batchEntry.m_traceId = it->second.traceId;
		m_completeStows.push_back(std::move(batchEntry));

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
			"StowAggregateEnd",
			"Queued Stow for Aggregate. batchId[$$]",
			STraceScope::GetTraceId(),
			batchId,
			it->second.traceId);

		_InterlockedExchangeAdd(
			reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingStows),
			static_cast<int>(it->second.batch.m_requests.size()));

		m_stowBatches.erase(it);
	}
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

	const STraceId traceId = STraceScope::GetTraceId();
	const EntityId rootEntityId = pRootRepEnt->GetEntityId();

	cigFld::ContentList entityList(static_cast<int>(entitiesToBury.size()));

	SEntityGraphServiceRequest_Bury buryReq;
	buryReq.m_traceId = traceId;
	buryReq.m_rootEntityId = rootEntityId;

	buryReq.m_entityIdsToBury.reserve(entitiesToBury.size());
	for (const CigPODWeakPtr<const CReplicatedEntity>& pEntity : entitiesToBury)
	{
		if (pEntity.IsValid())
		{
			const EntityId entId = pEntity->GetEntityId();
			entityList.Add(cigTraceFld_entityId<cigTraceFldDef_EntityId>(entId));
			buryReq.m_entityIdsToBury.push_back(entId);
		}
	}

	m_completeBuries.push_back(std::move(buryReq));

	cigTrace(
		static_cast<ESeverity>(6),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166), static_cast<ETraceTag>(34), static_cast<ETraceTag>(111) },
		"Bury Entities",
		"Root entityId=$$, class=\"$$\", numListedEntities=$$",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(rootEntityId),
		cigTraceFld_text<cigTraceFldDef_Name>(pRootRepEnt->GetName()),
		static_cast<uint64_t>(entitiesToBury.size()),
		traceId,
		entityList);

	_InterlockedIncrement(reinterpret_cast<volatile signed int*>(&m_egsStats.m_numPendingBuries));
}

void CEntityGraphService::PushStowCompleteNotification(
	EntityId entityId,
	const SStowRequest& stowRequest,
	const CigError& status)
{
	if (stowRequest.serviceId.empty() || stowRequest.topic.empty())
	{
		return;
	}

	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
		"Push Stow Complete Notification",
		"Notifying Requestor of the completion of a stow request. EntityId=$$ Target=$$ ServiceId=$$",
		STraceScope::GetTraceId(),
		cigTraceFld_entityId<cigTraceFldDef_EntityId>(entityId),
		cigTraceFld_text<cigTraceFldDef_Text>(stowRequest.topic.c_str()),
		cigTraceFld_text<cigTraceFldDef_Text>(stowRequest.serviceId.c_str()),
		status);

	SPushMessageEnvelope envelope;
	envelope.addresses.broadcastFlags = 0;
	envelope.priority = 0;
	envelope.scope = ePushSubscriptionScope_Shard;
	envelope.addresses.services.push_back(stowRequest.serviceId);

	SPushSystemTopic topic;
	topic.topic = stowRequest.topic.c_str();
	topic.load_flags = 0;
	envelope.topics.topics.push_back(topic);

	sc::external::common::command::v1::CommandResponseBody body;
	body.set_id(stowRequest.commandId.c_str());

	const CigRichError richError(status.m_status);
	const google::rpc::Status* pGrpcStatus = richError.GetGrpcRichError();
	if (pGrpcStatus != nullptr)
	{
		body.mutable_status()->CopyFrom(*pGrpcStatus);
	}
	else
	{
		CRY_ASSERT(pGrpcStatus);
	}

	std::function<void(bool, const CigError&)> cb;
	gEnv->pCIGServices->GetInternal()->GetPushSystemPublisher()->Publish(body, envelope, cb);
}

void CEntityGraphService::ListenForCrossShardStows(CigFunction<void(EntityId)>&& callback)
{
	SPushMessageSubscription<sc::external::common::command::v1::CommandResponseBody> subscription;
	SPushSystemTopic topic;
	CryStackStringT<char, 512> topicStr;
	topicStr.Format("%s/cross-shard-stow", gEnv->GetShardId());
	topic.topic = topicStr.c_str();
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	subscription.onMessage = [this, callback = std::move(callback)](
		unsigned int,
		const sc::external::common::command::v1::CommandResponseBody& body,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		const SRequestId requestId(STraceScope::GetTraceId(), body.id().c_str());
		CRY_ASSERT(requestId.m_entityId != INVALID_ENTITYID);
		if (requestId.m_entityId != INVALID_ENTITYID)
		{
			cigTrace(
				static_cast<ESeverity>(5),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"Cross Shard Stow Notification",
				"Received cross shard stow push notification. EntityId[$$] SequenceId[$$] CommandId[$$]",
				STraceScope::GetTraceId(),
				requestId.m_entityId,
				cigTraceFld_text<cigTraceFldDef_CommandId>(body.id().c_str()));

			const EntityId entId = requestId.m_entityId;
			m_completeRequestQueue.Push([callback, entId]() mutable
			{
				callback(entId);
			});
		}
	};

	m_crossShardStowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::common::command::v1::CommandResponseBody>(subscription);
}

void CEntityGraphService::ListenForForeignStows(CigFixedSizeFunction<8, 0, void(const eastl::span<EntityId>&)>&& callback)
{
	SPushMessageSubscription<sc::game::shard_sup::v1::ForeignStow> subscription;
	SPushSystemTopic topic;
	CryStackStringT<char, 512> topicStr;
	topicStr.Format("%s/foreign-stow", gEnv->GetShardId());
	topic.topic = topicStr.c_str();
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	subscription.onMessage = [this, callback = std::move(callback)](
		unsigned int,
		const sc::game::shard_sup::v1::ForeignStow& notification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		eastl::vector<EntityId> entityIds;
		entityIds.reserve(static_cast<size_t>(notification.entity_ids_size()));
		cigFld::ContentList entityIdList(10);
		for (int i = 0; i < notification.entity_ids_size(); ++i)
		{
			const EntityId entId(notification.entity_ids(i));
			entityIdList.Add(cigTraceFld_entityId<cigTraceFldDef_EntityId>(entId));
			entityIds.push_back(entId);
		}

		cigTrace(
			static_cast<ESeverity>(5),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
			"Foreign Stow (Notification)",
			"Received foreign stow push notification",
			STraceScope::GetTraceId(),
			entityIdList);

		m_completeRequestQueue.Push([callback, entityIds = std::move(entityIds)]() mutable
		{
			callback(eastl::span<EntityId>(entityIds.data(), entityIds.size()));
		});
	};

	m_foreignStowSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::game::shard_sup::v1::ForeignStow>(subscription);
}

void CEntityGraphService::ListenForEntityOwnershipChanges(
	CigFixedSizeFunction<8, 0, void(EntityId, const SReplicatedOwnership&)>&& callback)
{
	SPushMessageSubscription<sc::external::services::entitygraph::v1::EntitiesOwnershipUpdated> subscription;
	SPushSystemTopic topic;
	topic.topic = "entity_graph/entities/EntitiesOwnershipUpdate";
	topic.load_flags = 0;
	subscription.topics.topics.push_back(topic);
	subscription.scope = ePushSubscriptionScope_Shard;

	subscription.onMessage = [this, callback = std::move(callback)](
		unsigned int,
		const sc::external::services::entitygraph::v1::EntitiesOwnershipUpdated& notification,
		const std::vector<SPushSystemNotificationTopic>&)
	{
		CIG_PROFILE_FUNCTION(PROFILE_NETWORK);
		for (int i = 0; i < notification.updates_size(); ++i)
		{
			const sc::external::services::entitygraph::v1::EntityOwnershipUpdate& update = notification.updates(i);
			const EntityId entId(update.entity_id());
			SReplicatedOwnership ownership;
			ownership.m_ownerId = EntityId(update.owner_id());
			ownership.m_lastStatusChangeTime = CTimeValue(static_cast<int64_t>(update.ownership_timestamp().seconds()) * 10000000LL);
			ownership.m_status = static_cast<EItemOwnershipStatus>(update.ownership_status());

			m_completeRequestQueue.Push([callback, entId, ownership]() mutable
			{
				callback(entId, ownership);
			});

			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(93) },
				"Entity Ownership Status Notification",
				"Received entity ownership status change push notification. EntityId[$$] OwnerId[$$] Status[$$] Time[$$]",
				STraceScope::GetTraceId(),
				entId,
				ownership.m_ownerId,
				static_cast<uint32_t>(ownership.m_status),
				static_cast<float>(ownership.m_lastStatusChangeTime.GetSeconds()));
		}
	};

	m_entityOwnershipChangeSubscription = gEnv->pCIGServices->GetExternal()->GetPushSystemSubscriptions()->Subscribe<sc::external::services::entitygraph::v1::EntitiesOwnershipUpdated>(subscription);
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

		for (const SEntityGraphServiceRequest_Stow& stowReq : stowBatch.m_request.m_requests)
		{
			const sc::external::services::entitygraph::v1::TransMutationArguments& args = stowReq.m_preparedRequest.body().arguments();
			cigTrace(
				static_cast<ESeverity>(7),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
				"StowAggregateSendAsyncRequest",
				"Send Stow Batch to EG. CommandId[$$] Partition[$$]",
				cigTraceFld_text<cigTraceFldDef_CommandId>(args.id().c_str()),
				cigTraceFld_text<cigTraceFldDef_Partition>(args.partitioning_key().c_str()));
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

	cigTrace(
		static_cast<ESeverity>(7),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
		"EGS Rpc Send",
		"Sending request. Type=$$",
		cigTraceFld_text<cigTraceFldDef_Type>(TRequest::GetRequestName()));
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

	cigTrace(
		static_cast<ESeverity>(7),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
		"EGS Stream Send",
		"Sending request. Type=$$",
		cigTraceFld_text<cigTraceFldDef_Type>(TQuery::GetRequestName()));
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
