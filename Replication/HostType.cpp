#include "StdAfx.h"
#include "HostType.h"

const char* GetHostTypeAsString(EHostType hostType)
{
	switch (hostType)
	{
	case EHostType::Invalid:
		return "None";
	case EHostType::Replicant:
		return "Replicant";
	case EHostType::GameServer:
		return "GameServer";
	case EHostType::GameClient:
		return "GameClient";
	default:
		return "Invalid HostType";
	}
}
