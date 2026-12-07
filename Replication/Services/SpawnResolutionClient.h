#pragma once

#include <CigServices/Future.h>
#include <CryCore/Containers/phmap_adapter.h>
#include <CryNetwork/INetwork.h>
#include <CrySystem/TimeValue.h>
#include <EASTL/map.h>
#include <EASTL/vector.h>
#include <EASTL/vector_set.h>

#include <functional>
#include <memory>
#include <utility>

class CReplicationModel;
class CSpawnResolutionNetworkBridge;
struct IReplicationView;

class CSpawnResolutionClient
{
public:
	struct SActiveResolutionRequest
	{
		SActiveResolutionRequest(
			const SSpawnResolutionRequest& data,
			CPromise<SSpawnResolutionResult>&& promise,
			CTimeValue startTime)
			: m_data(data)
			, m_promise(std::move(promise))
			, m_startTime(startTime)
			, m_failureStartTime(0.0)
			, m_retryRunningTime(0.0)
			, m_retryBackOff{ CTimeValue(0.0), CTimeValue(1.0) }
			, m_retryBackOffIndex(0)
		{
		}

		SSpawnResolutionRequest m_data;
		CPromise<SSpawnResolutionResult> m_promise;
		CTimeValue m_startTime;
		CTimeValue m_failureStartTime;
		CTimeValue m_retryRunningTime;
		CTimeValue m_retryBackOff[2];
		unsigned int m_retryBackOffIndex;
	};

	CSpawnResolutionClient(CReplicationModel* pModel, CSpawnResolutionNetworkBridge* pNetworkBridge);
	~CSpawnResolutionClient() = default;

	void NetworkTick();
	CFuture<SSpawnResolutionResult> RequestResolveLocationAndUnstow(SSpawnResolutionRequest&& request);
	bool CancelResolveLocationAndUnstow(const CryGUID& requestId);
	void NotifyServerViewRemoval(std::weak_ptr<IReplicationView> pView);
	void RecvLocationResolutionResult(
		std::weak_ptr<IReplicationView> pSourceView,
		const CryGUID& requestId,
		SSpawnResolutionResult&& result);

private:
	void SendAndTrackRequest(SSpawnResolutionRequest&& request);

	cig::phmap_adapter::node_hash_map<
		CryGUID,
		std::shared_ptr<SActiveResolutionRequest>,
		cig::hash<CryGUID>,
		cig::equal_to<CryGUID>,
		eastl::allocator> m_activeRequests;

	eastl::vector<std::shared_ptr<SActiveResolutionRequest>, eastl::allocator> m_pendingResends;

	eastl::map<
		std::weak_ptr<IReplicationView>,
		eastl::vector_set<CryGUID, cig::less<CryGUID>, eastl::allocator, eastl::vector<CryGUID, eastl::allocator>>,
		std::owner_less<std::weak_ptr<IReplicationView>>,
		eastl::allocator> m_inflightRequestIdsByView;

	cig::phmap_adapter::node_hash_map<
		CryGUID,
		std::weak_ptr<IReplicationView>,
		cig::hash<CryGUID>,
		cig::equal_to<CryGUID>,
		eastl::allocator> m_requestViewLookup;

	CSpawnResolutionNetworkBridge* m_pNetworkBridge;
	CReplicationModel* m_pModel;
};
