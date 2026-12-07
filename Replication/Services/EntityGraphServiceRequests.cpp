#include "StdAfx.h"
#include "EntityGraphServiceRequests.h"

#include <utility>
#include <EASTL/variant.h>

#include <CryCore/Assert/CigAssert.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/Profiling/CigProfile.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CrySystem/Trace/STraceScope.h>

#include "NetCVars.h"
#include "Replication/ReplicationViewEntityGraph.h"
#include "Replication/Services/EntityGraphService.h"

void SEntityGraphServiceQuery_ZoneHosts::Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	sc::external::services::entitygraph::v1::EntityQueryStreamRequestBody* pBody = entityQueryRequest.mutable_body();
	pBody->set_batch_size(CNetCVars::Get().net_entity_graph_query_streaming_batchsize);

	sc::external::services::entitygraph::v1::Scope* pScope = pBody->mutable_scope();
	pScope->set_type(sc::external::services::entitygraph::v1::SCOPE_TYPE_SHARD);
	pScope->set_shard_id(gEnv->GetShardId());

	sc::external::services::entitygraph::v1::EntityGraphStreamQuery* pQuery = pBody->mutable_query();
	pQuery->set_entity_id(m_queryRoot.m_value);
	pQuery->set_snapshots(true);

	sc::external::services::entitygraph::v1::EntityPruneConstraint* pPrune = pQuery->mutable_prune();
	pPrune->set_from_root_node(true);

	sc::external::services::entitygraph::v1::NodeLabelFilter* pFromFilter = pPrune->mutable_from()->mutable_node_label_filter();
	pFromFilter->set_mode(sc::external::services::entitygraph::v1::FILTER_MODE_INCLUDE);
	pFromFilter->add_node_labels(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(6));
}

void SEntityGraphServiceQuery_ZoneHosts::Complete(
	CEntityGraphService& egService,
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
	bool bSuccess,
	const CigError&)
{
	STraceAutoScope traceScope(m_pQueryContext->m_traceId);

	if (m_pQueryContext->m_code == eEGRC_OK)
	{
		if (!bSuccess)
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"QueryZoneHostsFailed",
				"QueryZoneHosts failed. EntityId=$$",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_queryRoot));

			m_pQueryContext->m_code = eEGRC_FAILED_SERVICE_INTERNAL;
			m_pQueryContext->m_endCallback(m_pQueryContext->m_code);
			return;
		}

		OnComplete(response);

		SQueryResponseParams params;
		params.m_queryRoot = m_queryRoot;
		params.m_excludeRoot = m_bExcludeRoot;
		params.m_recurseOn.push_back(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(6));
		egService.QueueEntityQueryResponse(std::move(params), m_pQueryContext, std::move(response));
	}
}

void SEntityGraphServiceQuery_StreamingGroup::Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest)
{
	CIG_PROFILE_FUNCTION(PROFILE_NETWORK);

	sc::external::services::entitygraph::v1::EntityQueryStreamRequestBody* pBody = entityQueryRequest.mutable_body();
	pBody->set_batch_size(CNetCVars::Get().net_entity_graph_query_streaming_batchsize);

	sc::external::services::entitygraph::v1::Scope* pScope = pBody->mutable_scope();
	pScope->set_type(sc::external::services::entitygraph::v1::SCOPE_TYPE_SHARD);
	pScope->set_shard_id(gEnv->GetShardId());

	sc::external::services::entitygraph::v1::EntityGraphStreamQuery* pQuery = pBody->mutable_query();
	pQuery->set_entity_id(m_queryRoot.m_value);
	pQuery->set_snapshots(true);
}

void SEntityGraphServiceQuery_StreamingGroup::Complete(
	CEntityGraphService& egService,
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
	bool bSuccess,
	const CigError&)
{
	STraceAutoScope traceScope(m_pQueryContext->m_traceId);

	if (m_pQueryContext->m_code == eEGRC_OK)
	{
		if (bSuccess)
		{
			OnComplete(response);

			SQueryResponseParams params;
			params.m_queryRoot = m_queryRoot;
			params.m_excludeRoot = false;
			egService.QueueEntityQueryResponse(std::move(params), m_pQueryContext, std::move(response));
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"QueryStreamingGroupFailed",
				"QueryStreamingGroup failed. EntityId=$$",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_queryRoot));

			m_pQueryContext->m_code = eEGRC_FAILED_SERVICE_INTERNAL;
			m_pQueryContext->m_endCallback(m_pQueryContext->m_code);
		}
	}
}

void SEntityGraphServiceQuery_UniverseUnstreamables::Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest)
{
	sc::external::services::entitygraph::v1::EntityQueryStreamRequestBody* pBody = entityQueryRequest.mutable_body();
	pBody->set_batch_size(CNetCVars::Get().net_entity_graph_query_streaming_batchsize);

	sc::external::services::entitygraph::v1::Scope* pScope = pBody->mutable_scope();
	pScope->set_type(sc::external::services::entitygraph::v1::SCOPE_TYPE_SHARD);
	pScope->set_shard_id(gEnv->GetShardId());

	sc::external::services::entitygraph::v1::EntityGraphStreamQuery* pQuery = pBody->mutable_query();
	pQuery->set_entity_id(m_queryRoot.m_value);
	pQuery->set_snapshots(true);

	sc::external::services::entitygraph::v1::EntityPruneConstraint* pPrune = pQuery->mutable_prune();
	pPrune->set_from_root_node(true);

	sc::external::services::entitygraph::v1::NodeLabelFilter* pFromFilter = pPrune->mutable_from()->mutable_node_label_filter();
	pFromFilter->set_mode(sc::external::services::entitygraph::v1::FILTER_MODE_INCLUDE);
	pFromFilter->add_node_labels(static_cast<sc::external::services::entitygraph::v1::EntityNodeLabel>(4));
}

void SEntityGraphServiceQuery_UniverseUnstreamables::Complete(
	CEntityGraphService& egService,
	sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response,
	bool bSuccess,
	const CigError&)
{
	STraceAutoScope traceScope(m_pQueryContext->m_traceId);

	if (m_pQueryContext->m_code == eEGRC_OK)
	{
		if (bSuccess)
		{
			OnComplete(response);

			SQueryResponseParams params;
			params.m_queryRoot = m_queryRoot;
			params.m_excludeRoot = false;
			egService.QueueEntityQueryResponse(std::move(params), m_pQueryContext, std::move(response));
		}
		else
		{
			cigTrace(
				static_cast<ESeverity>(4),
				{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113) },
				"QueryUniverseUnstreamablesFailed",
				"QueryUniverseUnstreamables failed. EntityId=$$",
				cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_queryRoot));

			m_pQueryContext->m_code = eEGRC_FAILED_SERVICE_INTERNAL;
			m_pQueryContext->m_endCallback(m_pQueryContext->m_code);
		}
	}
}

void SEntityGraphServiceRequest_Stow::SerializeCreateInventoryArguments(
	sc::external::services::entitygraph::v1::CreateInventoryArguments* inventoryArguments,
	const SInventoryConfiguration& inventoryConfig)
{
	inventoryArguments->set_reference(inventoryConfig.id.m_holderId);

	sc::external::services::entitygraph::v1::InventoryNodeProperties* pProperties = inventoryArguments->mutable_properties();
	if (inventoryConfig.type.index() == 0)
	{
		pProperties->set_inventory_type(sc::external::services::entitygraph::v1::INVENTORY_TYPE_PERSONAL);
	}
	else if (inventoryConfig.type.index() == 1)
	{
		pProperties->set_inventory_type(sc::external::services::entitygraph::v1::INVENTORY_TYPE_PHYSICAL);
		const SPhysicalInventoryConfiguration& physicalConfig = eastl::get<1>(inventoryConfig.type);
		sc::external::services::entitygraph::v1::PhysicalInventoryConfiguration* pPhysical = pProperties->mutable_configuration()->mutable_physical();
		pPhysical->set_capacity(physicalConfig.capacity);
		pPhysical->set_occupancy(physicalConfig.occupancy);
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(50), static_cast<ETraceTag>(83) },
			"SEntityGraphServiceRequest_Stow::SerializeCreateInventoryArguments",
			"Unhandled Inventory Type");
	}

	pProperties->set_owner_id(inventoryConfig.ownerId);
	pProperties->set_generation(gEnv->pSystem->GetBuildInfo().GenerationId);

	const CryStackStringT<char, 512> inventoryIdStr = inventoryConfig.id.ToString();
	pProperties->set_id(inventoryIdStr.c_str());
	pProperties->set_name(inventoryIdStr.c_str());

	const char* szContext = "UNDEFINED";
	switch (inventoryConfig.id.m_context)
	{
	case 0:
		szContext = "Container";
		break;
	case 1:
		szContext = "Debug";
		break;
	case 2:
		szContext = "Entitlement";
		break;
	case 3:
		szContext = "Location";
		break;
	case 4:
		szContext = "PlayerInventory";
		break;
	case 5:
		szContext = "Prison";
		break;
	case 6:
		szContext = "PersonalEntityInventory";
		break;
	case 7:
		szContext = "Hangar";
		break;
	case 8:
		szContext = "Mission";
		break;
	case 9:
		szContext = "ClientOnly";
		break;
	case 10:
		szContext = "Undefined";
		break;
	default:
		szContext = "UNDEFINED";
		break;
	}

	pProperties->set_context(szContext);
	pProperties->set_subject_id(inventoryConfig.id.m_subject);
	pProperties->set_shared(false);
}

void SEntityGraphServiceRequest_Stow::Generate(sc::internal::services::entitygraph::v1::StowRequest& stowRequest)
{
	stowRequest.CopyFrom(m_preparedRequest);

	sc::external::services::entitygraph::v1::StowRequestBody* pBody = stowRequest.mutable_body();
	cigTrace(
		static_cast<ESeverity>(5),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
		"Generate Stow Request",
		"EntityId[$$] TargetShardId[$$] LocalShardId[$$]",
		m_rootEntityId,
		pBody->from_shard_id(),
		gEnv->GetShardId());

	if (pBody->from_shard_id().empty())
	{
		pBody->set_from_shard_id(gEnv->GetShardId());
	}

	sc::external::services::entitygraph::v1::TransMutationArguments* pArguments = pBody->mutable_arguments();
	if (pArguments->id().empty())
	{
		CryGUID commandUuid;
		gEnv->pSystem->GenerateUUID(commandUuid);
		pArguments->set_id(CryGUID::Destruct(commandUuid).c_str());
	}

	pArguments->set_queueing(sc::external::services::entitygraph::v1::QUEUEING_TYPE_ASYNC);
	pArguments->set_partitioning_key(m_stowParams.inventoryId.ToString().c_str());

	const CTimeValue expiryTime = gEnv->pTimer->GetPosixTimeRaw() + CTimeValue::FromSeconds(CNetCVars::Get().net_entity_graph_stow_bury_expiry);
	pArguments->set_expiry(static_cast<uint64_t>(expiryTime.GetMilliSecondsAsInt64()));

	sc::external::services::entitygraph::v1::StowCommand* pStow = pBody->mutable_stow();
	sc::external::services::entitygraph::v1::StowCommand_Body* pStowBody = pStow->stow_size() != 0 ? pStow->mutable_stow(0) : pStow->add_stow();
	pStowBody->set_entity_id(m_rootEntityId.m_value);
	pStowBody->set_to_inventory_id(m_stowParams.inventoryId.ToString().c_str());

	if (m_stowParams.inventoryConfig.id.IsValid())
	{
		SerializeCreateInventoryArguments(pStowBody->mutable_target_inventory_lazy_creation(), m_stowParams.inventoryConfig);
	}

	if (m_stowParams.location.entityId != INVALID_ENTITYID && m_stowParams.location.locationId != 0)
	{
		sc::external::services::entitygraph::v1::EntityGraphCommand* pPostCommand = pStowBody->add_post_commands();
		sc::external::services::entitygraph::v1::ChangeLocationCommand_Body* pLocationBody = pPostCommand->mutable_change_location()->add_changes();
		pLocationBody->set_entity_id(m_stowParams.location.entityId.m_value);
		pLocationBody->set_location_id(m_stowParams.location.locationId);
	}

	pStowBody->set_rank(m_stowParams.rank.c_str());
	pStowBody->mutable_physical()->set_occupancy(m_stowParams.occupancy);

	cigTrace(
		static_cast<ESeverity>(7),
		{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
		"EntityGraphServiceSendAsyncRequestStowRequest",
		"Sending request. RootEntity[$$], Inventory[$$], CommandId[$$] Partition[$$]",
		m_rootEntityId,
		cigTraceFld_inventoryId<cigTraceFldDef_InventoryId>(m_stowParams.inventoryId.ToString().c_str()),
		cigTraceFld_text<cigTraceFldDef_CommandId>(stowRequest.body().arguments().id().c_str()),
		cigTraceFld_text<cigTraceFldDef_Partition>(stowRequest.body().arguments().partitioning_key().c_str()));

	m_commandId = stowRequest.body().arguments().id().c_str();
}

void SEntityGraphServiceRequest_Stow::Complete(
	CEntityGraphService& egService,
	sc::internal::services::entitygraph::v1::StowResponse&&,
	bool bSuccess,
	const CigError& status) const
{
	if (bSuccess)
	{
		cigTrace(
			static_cast<ESeverity>(7),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
			"StowComplete",
			"Entity successfully stowed. EntityId=$$. CommandId[$$]",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_rootEntityId),
			cigTraceFld_text<cigTraceFldDef_CommandId>(m_commandId.c_str()));
	}
	else
	{
		cigTrace(
			static_cast<ESeverity>(4),
			{ static_cast<ETraceTag>(220), static_cast<ETraceTag>(110), static_cast<ETraceTag>(144), static_cast<ETraceTag>(50), static_cast<ETraceTag>(113), static_cast<ETraceTag>(166) },
			"StowFailed",
			"Failed to stow Entity. EntityId=$$. CommandId[$$]",
			cigTraceFld_entityId<cigTraceFldDef_EntityId>(m_rootEntityId),
			cigTraceFld_text<cigTraceFldDef_CommandId>(m_commandId.c_str()));

		egService.GetReplicationView()->PullActivatedSubTree(m_rootEntityId, SInventoryId::INVALID);
	}

	egService.PushStowCompleteNotification(m_rootEntityId, m_stowParams, status);
	egService.DecrementPendingStows();
}

void SEntityGraphServiceRequest_Stow::Merge(
	sc::internal::services::entitygraph::v1::StowRequest& stowRequest,
	sc::internal::services::entitygraph::v1::StowRequest& batchRequest)
{
	sc::external::services::entitygraph::v1::StowRequestBody* pStowBody = stowRequest.mutable_body();
	sc::external::services::entitygraph::v1::StowCommand* pStowCommand = pStowBody->mutable_stow();

	sc::external::services::entitygraph::v1::StowRequestBody* pBatchBody = batchRequest.mutable_body();
	sc::external::services::entitygraph::v1::StowCommand* pBatchCommand = pBatchBody->mutable_stow();

	if (pBatchCommand->stow_size() == 0)
	{
		pBatchBody->set_from_shard_id(pStowBody->from_shard_id());
		*pBatchBody->mutable_arguments() = std::move(*pStowBody->mutable_arguments());
	}

	CRY_ASSERT(pStowCommand->stow_size() == 1);
	*pBatchCommand->add_stow() = std::move(*pStowCommand->mutable_stow(0));
}
