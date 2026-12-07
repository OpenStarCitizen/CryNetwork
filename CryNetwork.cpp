#include "StdAfx.h"
#include "Network.h"
#include <CrySystem/CryModule.h>
#include <new>

extern alignas(64) uint8_t g_networkPlacementStorage[sizeof(CNetwork)];

extern "C" CRYNETWORK_API INetwork* InitializeModule_CryNetwork(ISystem* pSystem, const SSystemInitParams& rInitParams)
{
	RegisterPerModuleGlobalsInCrySystem(pSystem, "CryNetwork", EStarEngineModule::CryNetwork, false);

	CNetwork* pNetwork = nullptr;
	if (CNetwork::s_pThis != nullptr)
	{
		CRY_ASSERT_MESSAGE(false, "CNetwork already created");
		pNetwork = CNetwork::s_pThis;
	}
	else
	{
		CRY_ASSERT(reinterpret_cast<uintptr_t>(g_networkPlacementStorage) % alignof(CNetwork) == 0);
		pNetwork = new (g_networkPlacementStorage) CNetwork();
		if (!pNetwork->Init())
		{
			if (CNetwork::s_pThis == pNetwork)
			{
				pNetwork->~CNetwork();
				CRY_ASSERT(CNetwork::s_pThis == nullptr);
			}
			pNetwork = nullptr;
		}
	}

	const char* szVersion = nullptr;
	if (gEnv->bIsService)
	{
		szVersion = "GRPC SERVICE";
	}
	else
	{
		szVersion = gEnv->bDedicated ? "DEDICATED SERVER" : "CLIENT";
	}

	CIG_TRACE_LOG(
		{ ETraceTag::Team_Network, ETraceTag::Network },
		"NetworkVersion",
		"$$, $$",
		cigTraceFld_text<cigTraceFldDef_Text>("PROFILE"),
		szVersion);

	return pNetwork;
}
