using System;
using System.Runtime.CompilerServices;

namespace SecurityDriven.TinyORM
{
	using Utils;

	/// <summary>
	/// CallerIdentity class.
	/// </summary>
	public sealed class CallerIdentity
	{
		readonly Guid userId;
		internal readonly byte[] UserIdAsBytes;

		/// <summary>
		/// Initializes a new instance of the <see cref="CallerIdentity"/> class.
		/// </summary>
		/// <param name="userId">The user id.</param>
		[MethodImpl(MethodImplOptions.AggressiveInlining)]
		public CallerIdentity(Guid userId)
		{
			this.userId = userId;
			this.UserIdAsBytes = (userId == Guid.Empty)
				? Util.ZeroLengthArray<byte>.Value
				: userId.ToByteArray();
		}//ctor

		/// <summary>
		/// Gets the user id.
		/// </summary>
		/// <value>The user id.</value>
		public Guid UserId
		{
			[MethodImpl(MethodImplOptions.AggressiveInlining)]
			get { return this.userId; }
		}//UserId

		/// <summary>
		/// Gets the anonymous caller identity.
		/// </summary>
		/// <value>The anonymous caller identity.</value>
		public static readonly CallerIdentity Anonymous = new CallerIdentity(Guid.Empty);

		/// <summary>
		/// Gets the anonymous caller identity delegate.
		/// </summary>
		/// <value>The anonymous caller identity delegate.</value>
		public static readonly Func<CallerIdentity> AnonymousDelegate = static () => Anonymous;
	}// class CallerIdentity
}//ns