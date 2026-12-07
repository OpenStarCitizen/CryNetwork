#pragma once

#include "Utils/FunctorQueue.h"

#include <memory>

class CReplicationModel;
struct CryGUID;
struct IReplicationView;
struct SSpawnResolutionRequest;

class alignas(64) CSpawnResolutionNetworkBridge
{
public:
	explicit CSpawnResolutionNetworkBridge(CReplicationModel* pModel);

	void MainThreadTick();
	void AddToServiceQueue(SSpawnResolutionRequest&& request, std::weak_ptr<IReplicationView> pWeakSourceView);
	void CancelLocationResolutionRequest(const CryGUID& requestId, std::weak_ptr<IReplicationView> pWeakSourceView);

private:
	void OnServiceError(const CryGUID& requestId, std::weak_ptr<IReplicationView> pWeakSourceView);

	CFunctorQueue m_toGameQueue;
	CReplicationModel* m_pModel;
};
