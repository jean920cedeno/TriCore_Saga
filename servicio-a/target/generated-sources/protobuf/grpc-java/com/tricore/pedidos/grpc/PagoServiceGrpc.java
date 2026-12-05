package com.tricore.pedidos.grpc;

import static io.grpc.MethodDescriptor.generateFullMethodName;

/**
 * <pre>
 * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
 * </pre>
 */
@javax.annotation.Generated(
    value = "by gRPC proto compiler (version 1.68.2)",
    comments = "Source: pago.proto")
@io.grpc.stub.annotations.GrpcGenerated
public final class PagoServiceGrpc {

  private PagoServiceGrpc() {}

  public static final java.lang.String SERVICE_NAME = "tricore.pagos.PagoService";

  // Static method descriptors that strictly reflect the proto.
  private static volatile io.grpc.MethodDescriptor<com.tricore.pedidos.grpc.ProcesarPagoRequest,
      com.tricore.pedidos.grpc.ProcesarPagoResponse> getProcesarPagoMethod;

  @io.grpc.stub.annotations.RpcMethod(
      fullMethodName = SERVICE_NAME + '/' + "ProcesarPago",
      requestType = com.tricore.pedidos.grpc.ProcesarPagoRequest.class,
      responseType = com.tricore.pedidos.grpc.ProcesarPagoResponse.class,
      methodType = io.grpc.MethodDescriptor.MethodType.UNARY)
  public static io.grpc.MethodDescriptor<com.tricore.pedidos.grpc.ProcesarPagoRequest,
      com.tricore.pedidos.grpc.ProcesarPagoResponse> getProcesarPagoMethod() {
    io.grpc.MethodDescriptor<com.tricore.pedidos.grpc.ProcesarPagoRequest, com.tricore.pedidos.grpc.ProcesarPagoResponse> getProcesarPagoMethod;
    if ((getProcesarPagoMethod = PagoServiceGrpc.getProcesarPagoMethod) == null) {
      synchronized (PagoServiceGrpc.class) {
        if ((getProcesarPagoMethod = PagoServiceGrpc.getProcesarPagoMethod) == null) {
          PagoServiceGrpc.getProcesarPagoMethod = getProcesarPagoMethod =
              io.grpc.MethodDescriptor.<com.tricore.pedidos.grpc.ProcesarPagoRequest, com.tricore.pedidos.grpc.ProcesarPagoResponse>newBuilder()
              .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
              .setFullMethodName(generateFullMethodName(SERVICE_NAME, "ProcesarPago"))
              .setSampledToLocalTracing(true)
              .setRequestMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.tricore.pedidos.grpc.ProcesarPagoRequest.getDefaultInstance()))
              .setResponseMarshaller(io.grpc.protobuf.ProtoUtils.marshaller(
                  com.tricore.pedidos.grpc.ProcesarPagoResponse.getDefaultInstance()))
              .setSchemaDescriptor(new PagoServiceMethodDescriptorSupplier("ProcesarPago"))
              .build();
        }
      }
    }
    return getProcesarPagoMethod;
  }

  /**
   * Creates a new async stub that supports all call types for the service
   */
  public static PagoServiceStub newStub(io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<PagoServiceStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<PagoServiceStub>() {
        @java.lang.Override
        public PagoServiceStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new PagoServiceStub(channel, callOptions);
        }
      };
    return PagoServiceStub.newStub(factory, channel);
  }

  /**
   * Creates a new blocking-style stub that supports unary and streaming output calls on the service
   */
  public static PagoServiceBlockingStub newBlockingStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<PagoServiceBlockingStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<PagoServiceBlockingStub>() {
        @java.lang.Override
        public PagoServiceBlockingStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new PagoServiceBlockingStub(channel, callOptions);
        }
      };
    return PagoServiceBlockingStub.newStub(factory, channel);
  }

  /**
   * Creates a new ListenableFuture-style stub that supports unary calls on the service
   */
  public static PagoServiceFutureStub newFutureStub(
      io.grpc.Channel channel) {
    io.grpc.stub.AbstractStub.StubFactory<PagoServiceFutureStub> factory =
      new io.grpc.stub.AbstractStub.StubFactory<PagoServiceFutureStub>() {
        @java.lang.Override
        public PagoServiceFutureStub newStub(io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
          return new PagoServiceFutureStub(channel, callOptions);
        }
      };
    return PagoServiceFutureStub.newStub(factory, channel);
  }

  /**
   * <pre>
   * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
   * </pre>
   */
  public interface AsyncService {

    /**
     * <pre>
     * Procesa un pago de forma sincrona (unary).
     * </pre>
     */
    default void procesarPago(com.tricore.pedidos.grpc.ProcesarPagoRequest request,
        io.grpc.stub.StreamObserver<com.tricore.pedidos.grpc.ProcesarPagoResponse> responseObserver) {
      io.grpc.stub.ServerCalls.asyncUnimplementedUnaryCall(getProcesarPagoMethod(), responseObserver);
    }
  }

  /**
   * Base class for the server implementation of the service PagoService.
   * <pre>
   * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
   * </pre>
   */
  public static abstract class PagoServiceImplBase
      implements io.grpc.BindableService, AsyncService {

    @java.lang.Override public final io.grpc.ServerServiceDefinition bindService() {
      return PagoServiceGrpc.bindService(this);
    }
  }

  /**
   * A stub to allow clients to do asynchronous rpc calls to service PagoService.
   * <pre>
   * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
   * </pre>
   */
  public static final class PagoServiceStub
      extends io.grpc.stub.AbstractAsyncStub<PagoServiceStub> {
    private PagoServiceStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PagoServiceStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new PagoServiceStub(channel, callOptions);
    }

    /**
     * <pre>
     * Procesa un pago de forma sincrona (unary).
     * </pre>
     */
    public void procesarPago(com.tricore.pedidos.grpc.ProcesarPagoRequest request,
        io.grpc.stub.StreamObserver<com.tricore.pedidos.grpc.ProcesarPagoResponse> responseObserver) {
      io.grpc.stub.ClientCalls.asyncUnaryCall(
          getChannel().newCall(getProcesarPagoMethod(), getCallOptions()), request, responseObserver);
    }
  }

  /**
   * A stub to allow clients to do synchronous rpc calls to service PagoService.
   * <pre>
   * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
   * </pre>
   */
  public static final class PagoServiceBlockingStub
      extends io.grpc.stub.AbstractBlockingStub<PagoServiceBlockingStub> {
    private PagoServiceBlockingStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PagoServiceBlockingStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new PagoServiceBlockingStub(channel, callOptions);
    }

    /**
     * <pre>
     * Procesa un pago de forma sincrona (unary).
     * </pre>
     */
    public com.tricore.pedidos.grpc.ProcesarPagoResponse procesarPago(com.tricore.pedidos.grpc.ProcesarPagoRequest request) {
      return io.grpc.stub.ClientCalls.blockingUnaryCall(
          getChannel(), getProcesarPagoMethod(), getCallOptions(), request);
    }
  }

  /**
   * A stub to allow clients to do ListenableFuture-style rpc calls to service PagoService.
   * <pre>
   * Contrato gRPC: procesamiento de pagos (Servicio C - Go).
   * </pre>
   */
  public static final class PagoServiceFutureStub
      extends io.grpc.stub.AbstractFutureStub<PagoServiceFutureStub> {
    private PagoServiceFutureStub(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      super(channel, callOptions);
    }

    @java.lang.Override
    protected PagoServiceFutureStub build(
        io.grpc.Channel channel, io.grpc.CallOptions callOptions) {
      return new PagoServiceFutureStub(channel, callOptions);
    }

    /**
     * <pre>
     * Procesa un pago de forma sincrona (unary).
     * </pre>
     */
    public com.google.common.util.concurrent.ListenableFuture<com.tricore.pedidos.grpc.ProcesarPagoResponse> procesarPago(
        com.tricore.pedidos.grpc.ProcesarPagoRequest request) {
      return io.grpc.stub.ClientCalls.futureUnaryCall(
          getChannel().newCall(getProcesarPagoMethod(), getCallOptions()), request);
    }
  }

  private static final int METHODID_PROCESAR_PAGO = 0;

  private static final class MethodHandlers<Req, Resp> implements
      io.grpc.stub.ServerCalls.UnaryMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ServerStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.ClientStreamingMethod<Req, Resp>,
      io.grpc.stub.ServerCalls.BidiStreamingMethod<Req, Resp> {
    private final AsyncService serviceImpl;
    private final int methodId;

    MethodHandlers(AsyncService serviceImpl, int methodId) {
      this.serviceImpl = serviceImpl;
      this.methodId = methodId;
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public void invoke(Req request, io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        case METHODID_PROCESAR_PAGO:
          serviceImpl.procesarPago((com.tricore.pedidos.grpc.ProcesarPagoRequest) request,
              (io.grpc.stub.StreamObserver<com.tricore.pedidos.grpc.ProcesarPagoResponse>) responseObserver);
          break;
        default:
          throw new AssertionError();
      }
    }

    @java.lang.Override
    @java.lang.SuppressWarnings("unchecked")
    public io.grpc.stub.StreamObserver<Req> invoke(
        io.grpc.stub.StreamObserver<Resp> responseObserver) {
      switch (methodId) {
        default:
          throw new AssertionError();
      }
    }
  }

  public static final io.grpc.ServerServiceDefinition bindService(AsyncService service) {
    return io.grpc.ServerServiceDefinition.builder(getServiceDescriptor())
        .addMethod(
          getProcesarPagoMethod(),
          io.grpc.stub.ServerCalls.asyncUnaryCall(
            new MethodHandlers<
              com.tricore.pedidos.grpc.ProcesarPagoRequest,
              com.tricore.pedidos.grpc.ProcesarPagoResponse>(
                service, METHODID_PROCESAR_PAGO)))
        .build();
  }

  private static abstract class PagoServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoFileDescriptorSupplier, io.grpc.protobuf.ProtoServiceDescriptorSupplier {
    PagoServiceBaseDescriptorSupplier() {}

    @java.lang.Override
    public com.google.protobuf.Descriptors.FileDescriptor getFileDescriptor() {
      return com.tricore.pedidos.grpc.PagoProto.getDescriptor();
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.ServiceDescriptor getServiceDescriptor() {
      return getFileDescriptor().findServiceByName("PagoService");
    }
  }

  private static final class PagoServiceFileDescriptorSupplier
      extends PagoServiceBaseDescriptorSupplier {
    PagoServiceFileDescriptorSupplier() {}
  }

  private static final class PagoServiceMethodDescriptorSupplier
      extends PagoServiceBaseDescriptorSupplier
      implements io.grpc.protobuf.ProtoMethodDescriptorSupplier {
    private final java.lang.String methodName;

    PagoServiceMethodDescriptorSupplier(java.lang.String methodName) {
      this.methodName = methodName;
    }

    @java.lang.Override
    public com.google.protobuf.Descriptors.MethodDescriptor getMethodDescriptor() {
      return getServiceDescriptor().findMethodByName(methodName);
    }
  }

  private static volatile io.grpc.ServiceDescriptor serviceDescriptor;

  public static io.grpc.ServiceDescriptor getServiceDescriptor() {
    io.grpc.ServiceDescriptor result = serviceDescriptor;
    if (result == null) {
      synchronized (PagoServiceGrpc.class) {
        result = serviceDescriptor;
        if (result == null) {
          serviceDescriptor = result = io.grpc.ServiceDescriptor.newBuilder(SERVICE_NAME)
              .setSchemaDescriptor(new PagoServiceFileDescriptorSupplier())
              .addMethod(getProcesarPagoMethod())
              .build();
        }
      }
    }
    return result;
  }
}
