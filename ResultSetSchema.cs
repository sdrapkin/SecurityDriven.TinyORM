using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;

namespace SecurityDriven.TinyORM
{
	using Utils;

	#region ResultSetSchema
	public sealed class ResultSetSchema
	{
		public readonly int ResultSetId;
		public readonly Dictionary<string, int> FieldMap;
		public readonly string[] FieldNames;

		object firstSetterPlan;
		ConcurrentDictionary<Type, object> extraSetterPlans;

		public ResultSetSchema(int resultSetId, Dictionary<string, int> fieldMap, string[] fieldNames)
		{
			this.ResultSetId = resultSetId;
			this.FieldMap = fieldMap ?? throw new ArgumentNullException(nameof(fieldMap));
			this.FieldNames = fieldNames ?? throw new ArgumentNullException(nameof(fieldNames));
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal SetterPlan<T> GetSetterPlan<T>() where T : class
		{
			if (Volatile.Read(ref this.firstSetterPlan) is SetterPlan<T> plan)
			{
				return plan;
			}

			return GetSetterPlanSlow<T>();
		}// GetSetterPlan<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		SetterPlan<T> GetSetterPlanSlow<T>() where T : class
		{
			var first = Volatile.Read(ref this.firstSetterPlan);
			if (first == null)
			{
				var created = BuildSetterPlan<T>();
				var existing = Interlocked.CompareExchange(ref this.firstSetterPlan, created, null);
				if (existing == null) return created;
				if (existing is SetterPlan<T> existingTyped) return existingTyped;

				var dict = GetOrCreateExtraPlans();
				return (SetterPlan<T>)dict.GetOrAdd(typeof(T), created);
			}

			var extraPlans = GetOrCreateExtraPlans();
			if (extraPlans.TryGetValue(typeof(T), out var cached))
			{
				return (SetterPlan<T>)cached;
			}

			var plan = BuildSetterPlan<T>();
			return (SetterPlan<T>)extraPlans.GetOrAdd(typeof(T), plan);
		}// GetSetterPlanSlow<T>()

		[MethodImpl(MethodImplOptions.NoInlining)]
		ConcurrentDictionary<Type, object> GetOrCreateExtraPlans()
		{
			var extraPlans = Volatile.Read(ref this.extraSetterPlans);
			if (extraPlans != null) return extraPlans;

			var created = new ConcurrentDictionary<Type, object>();
			return Interlocked.CompareExchange(ref this.extraSetterPlans, created, null) ?? created;
		}// GetOrCreateExtraPlans()

		SetterPlan<T> BuildSetterPlan<T>() where T : class
		{
			var setters = ReflectionHelper_Setter<T>.Setters;
			var fieldNames = this.FieldNames;
			int fieldCount = fieldNames.Length;

			if (fieldCount == 0 || setters.Count == 0)
			{
				return new SetterPlan<T>(
					slots: Util.ZeroLengthArray<SetterSlot<T>>.Value,
					allPropertiesMatched: setters.Count == 0
				);
			}

			var slots = new SetterSlot<T>[fieldCount];
			int slotCount = 0;

			for (int i = 0; i < fieldCount; ++i)
			{
				if (setters.TryGetValue(fieldNames[i], out var setter))
				{
					slots[slotCount++] = new SetterSlot<T>(i, setter);
				}
			}//for

			if (slotCount == 0)
			{
				slots = Util.ZeroLengthArray<SetterSlot<T>>.Value;
			}
			else if (slotCount < fieldCount)
			{
				Array.Resize(ref slots, slotCount);
			}

			bool allPropertiesMatched = (this.FieldMap.Count == fieldCount) && (slotCount == setters.Count);
			return new SetterPlan<T>(slots, allPropertiesMatched);
		}// BuildSetterPlan<T>()
	}//class ResultSetSchema
	#endregion

	#region SetterSlot<T> & SetterPlan<T>
	internal readonly struct SetterSlot<T> where T : class
	{
		public readonly int ColumnIndex;
		public readonly Action<T, object> Setter;

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public SetterSlot(int columnIndex, Action<T, object> setter)
		{
			this.ColumnIndex = columnIndex;
			this.Setter = setter;
		}//ctor
	}//struct SetterSlot<T>

	internal sealed class SetterPlan<T> where T : class
	{
		public readonly SetterSlot<T>[] Slots;
		public readonly bool AllPropertiesMatched;
		CheckedSetterData<T> checkedData;

		public SetterPlan(SetterSlot<T>[] slots, bool allPropertiesMatched)
		{
			this.Slots = slots;
			this.AllPropertiesMatched = allPropertiesMatched;
		}//ctor

		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		internal CheckedSetterData<T> GetCheckedData(ResultSetSchema schema)
		{
			var data = Volatile.Read(ref this.checkedData);
			if (data != null) return data;

			return BuildCheckedData(schema);
		}// GetCheckedData()

		[MethodImpl(MethodImplOptions.NoInlining)]
		CheckedSetterData<T> BuildCheckedData(ResultSetSchema schema)
		{
			var setters = ReflectionHelper_Setter<T>.Setters;
			var fieldMap = schema.FieldMap;

			var matchedSlots = new SetterSlot<T>[setters.Count];
			int matchedCount = 0;
			List<string> missingList = null;

			foreach (var kvp in setters)
			{
				if (fieldMap.TryGetValue(kvp.Key, out int columnIndex))
				{
					matchedSlots[matchedCount++] = new SetterSlot<T>(columnIndex, kvp.Value);
				}
				else
				{
					if (missingList == null) missingList = new List<string>(4);
					missingList.Add(kvp.Key);
				}
			}//foreach

			if (matchedCount == 0)
			{
				matchedSlots = Util.ZeroLengthArray<SetterSlot<T>>.Value;
			}
			else if (matchedCount < matchedSlots.Length)
			{
				Array.Resize(ref matchedSlots, matchedCount);
			}

			var missingProperties = missingList != null ? missingList.ToArray() : Util.ZeroLengthArray<string>.Value;
			var created = new CheckedSetterData<T>(matchedSlots, missingProperties);
			return Interlocked.CompareExchange(ref this.checkedData, created, null) ?? created;
		}// BuildCheckedData()
	}//class SetterPlan<T>

	internal sealed class CheckedSetterData<T> where T : class
	{
		public readonly SetterSlot<T>[] Slots;
		public readonly string[] MissingProperties;

		public CheckedSetterData(SetterSlot<T>[] slots, string[] missingProperties)
		{
			this.Slots = slots;
			this.MissingProperties = missingProperties;
		}//ctor
	}//class CheckedSetterData<T>
	#endregion
}//ns