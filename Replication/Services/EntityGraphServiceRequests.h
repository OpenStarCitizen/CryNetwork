#pragma once

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>
#include <EASTL/fixed_vector.h>

#include <CryCore/Error/CigError.h>
#include <CryCore/Function/CigFunction.h>
#include <CryCore/Memory/CigPODWeakPtr.h>
#include <CryEntitySystem/IEntity.h>
#include <CryString/CryString.h>
#include <CrySystem/ISystem.h>
#include <CrySystem/ITimer.h>
#include <CrySystem/TimeValue.h>
#include <CrySystem/Trace/CigTrace.h>
#include <CrySystem/Trace/STraceScope.h>
#include <sc/external/services/entitygraph/v1/entitygraph.pb.h>
#include <sc/internal/services/entitygraph/v1/entitygraph.pb.h>

#include "Replication/SerializedMsgTypes.h"
#include "Replication/Services/EntityGraph/Stats.h"

class CEntityGraphService;
class CFunctorQueue;
class CReplicatedEntity;

enum EEntityGraphResponseCode : int8_t
{
	eEGRC_OK = 0x0,
	eEGRC_FAILED_SERVICE_INVALID_ARGUMENT = 0x1,
	eEGRC_FAILED_SERVICE_NOT_FOUND = 0x2,
	eEGRC_FAILED_SERVICE_PERMISSION_DENIED = 0x3,
	eEGRC_FAILED_SERVICE_RESOURCE_EXHAUSTED = 0x4,
	eEGRC_FAILED_SERVICE_UNAUTHENTICATED = 0x5,
	eEGRC_FAILED_SERVICE_INTERNAL = 0x6,
	eEGRC_FAILED_SERVICE_ABORTED = 0x7,
	eEGRC_FAILED_SERVICE_ALREADY_EXISTS = 0x8,
	eEGRC_FAILED_SERVICE_DEADLINE_EXCEEDED = 0x9,
	eEGRC_FAILED_SERVICE_OUT_OF_RANGE = 0xA,
	eEGRC_FAILED_SERVICE_PRECONDITION_FAILED = 0xB,
	eEGRC_FAILED_SERVICE_UNAVAILABLE = 0xC,
	eEGRC_FAILED_DATA_HIERARCHY = 0xD,
};

struct SQueryMetadata
{
	SInventoryId m_unstowedFrom;
	EntityId m_ownerId = INVALID_ENTITYID;
	EntityId m_queryRoot = INVALID_ENTITYID;
};

struct SEntityGraphServiceRequest
{
	STraceId m_traceId = STraceScope::GetTraceId();
};

struct SEntityGraphServiceRequest_Bury
{
	STraceId m_traceId;
	eastl::fixed_vector<EntityId, 16, true> m_entityIdsToBury;
	EntityId m_rootEntityId = INVALID_ENTITYID;
};

struct SEntityGraphServiceRequest_Stow
{
	static const char* GetRequestName() { return "Stow"; }
	static void SerializeCreateInventoryArguments(sc::external::services::entitygraph::v1::CreateInventoryArguments* inventoryArguments, const SInventoryConfiguration& inventoryConfig);
	void Generate(sc::internal::services::entitygraph::v1::StowRequest& stowRequest);
	void Complete(CEntityGraphService& egService, sc::internal::services::entitygraph::v1::StowResponse&& response, bool bSuccess, const CigError& status) const;
	static void Merge(sc::internal::services::entitygraph::v1::StowRequest& stowRequest, sc::internal::services::entitygraph::v1::StowRequest& batchRequest);

	EntityId m_rootEntityId = INVALID_ENTITYID;
	sc::internal::services::entitygraph::v1::StowRequest m_preparedRequest;
	SStowRequest m_stowParams;
	CryStringT<char> m_commandId;
};

template <typename TRequest>
struct SEntityGraphServiceRequest_Batched
{
	static const char* GetRequestName() { return TRequest::GetRequestName(); }

	template <typename TProtoRequest>
	void Generate(TProtoRequest& batchRequest)
	{
		for (TRequest& request : m_requests)
		{
			TProtoRequest elementRequest;
			request.Generate(elementRequest);
			TRequest::Merge(elementRequest, batchRequest);
		}
	}

	template <typename TProtoResponse>
	void Complete(CEntityGraphService& egService, const TProtoResponse&, bool bSuccess, const CigError& status) const
	{
		for (const TRequest& request : m_requests)
		{
			request.Complete(egService, TProtoResponse(), bSuccess, status);
		}
	}

	std::vector<TRequest> m_requests;
};

struct SEntityGraphServiceQuery : public SEntityGraphServiceRequest
{
	struct SQueryContext
	{
		SQueryContext()
			: m_startTime(gEnv->pTimer->GetAsyncTime())
		{
		}

		SQueryContext(SQueryContext&&) = default;
		~SQueryContext() = default;

		CigFunction<void(CigPODWeakPtr<CReplicatedEntity>, SQueryMetadata&)> m_streamingGroupCallback;
		CigFunction<bool(EEntityGraphResponseCode)> m_endCallback;
		SQueryMetadata m_metadata;
		EEntityGraphResponseCode m_code = eEGRC_OK;
		std::shared_ptr<CFunctorQueue> m_pQueue;
		STraceId m_traceId = STraceScope::GetTraceId();
		cig::eg::EQueryType m_queryType = static_cast<cig::eg::EQueryType>(5);
		CTimeValue m_startTime;
	};

	struct SQueryResponseParams
	{
		EntityId m_queryRoot = INVALID_ENTITYID;
		bool m_excludeRoot = false;
		std::vector<sc::external::services::entitygraph::v1::EntityNodeLabel> m_recurseOn;
	};

	struct SSubQueryContext
	{
		uint32_t m_queryParts = 0;
		CTimeValue m_startTime = gEnv->pTimer->GetAsyncTime();
		cig::eg::EQueryType m_queryType = static_cast<cig::eg::EQueryType>(5);
	};

	SEntityGraphServiceQuery(std::shared_ptr<SQueryContext> pQueryContext, cig::eg::CStats* stats)
		: SEntityGraphServiceRequest()
		, m_pQueryContext(std::move(pQueryContext))
		, m_pSubContext(std::make_shared<SSubQueryContext>())
		, m_pMergedResponse(std::make_shared<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse>())
		, m_stats(stats)
	{
		m_pSubContext->m_queryType = m_pQueryContext->m_queryType;
	}

	SEntityGraphServiceQuery(SEntityGraphServiceQuery&&) = default;
	~SEntityGraphServiceQuery() = default;

	std::shared_ptr<SQueryContext> m_pQueryContext;
	std::shared_ptr<SSubQueryContext> m_pSubContext;
	EntityId m_queryRoot = INVALID_ENTITYID;
	bool m_bExcludeRoot = false;
	std::shared_ptr<sc::internal::services::entitygraph::v1::EntityQueryStreamResponse> m_pMergedResponse;
	CTimeValue m_deadline;
	cig::eg::CStats* m_stats = nullptr;

protected:
	void OnComplete(const sc::internal::services::entitygraph::v1::EntityQueryStreamResponse& response)
	{
		const CTimeValue inflightTime = gEnv->pTimer->GetAsyncTime() - m_pSubContext->m_startTime;
		m_stats->OnQueryComplete(
			m_pQueryContext->m_queryType,
			static_cast<uint32_t>(response.body().results().nodes_size()),
			m_pSubContext->m_queryParts,
			inflightTime);
	}
};

struct SEntityGraphServiceQuery_ZoneHosts : public SEntityGraphServiceQuery
{
	using SEntityGraphServiceQuery::SEntityGraphServiceQuery;

	static const char* GetRequestName() { return "QueryZoneHosts"; }
	void Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest);
	void Complete(CEntityGraphService& egService, sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response, bool bSuccess, const CigError& status);
};

struct SEntityGraphServiceQuery_StreamingGroup : public SEntityGraphServiceQuery
{
	using SEntityGraphServiceQuery::SEntityGraphServiceQuery;

	static const char* GetRequestName() { return "QueryStreamingGroup"; }
	void Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest);
	void Complete(CEntityGraphService& egService, sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response, bool bSuccess, const CigError& status);
};

struct SEntityGraphServiceQuery_UniverseUnstreamables : public SEntityGraphServiceQuery
{
	using SEntityGraphServiceQuery::SEntityGraphServiceQuery;

	static const char* GetRequestName() { return "QueryUniverseUnstreamables"; }
	void Generate(sc::internal::services::entitygraph::v1::EntityQueryStreamRequest& entityQueryRequest);
	void Complete(CEntityGraphService& egService, sc::internal::services::entitygraph::v1::EntityQueryStreamResponse&& response, bool bSuccess, const CigError& status);
};
