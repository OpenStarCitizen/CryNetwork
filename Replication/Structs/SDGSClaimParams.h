#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <string>
#include "Replication/Enums/EDGSClaimOverloadProtection.h"

struct SDGSClaimParams
{
	std::string label;
	float reservedBias = 0;
	EDGSClaimOverloadProtection protection = EDGSClaimOverloadProtection::Unprotected;
	bool requireFreshDgs = false;

	void SetReservation(float bias)
	{
		reservedBias = std::clamp(bias, std::numeric_limits<float>::epsilon(), 1.0f);
	}

	void DeriveClaimBiasFromEntityCount(uint64_t count, float entitiesPerUnit, float maximum)
	{
		if (entitiesPerUnit <= 0 || maximum <= 0 || maximum > 1)
		{
			return;
		}
		const float units = static_cast<float>(count) / entitiesPerUnit;
		SetReservation(std::min(units, maximum));
	}
};
