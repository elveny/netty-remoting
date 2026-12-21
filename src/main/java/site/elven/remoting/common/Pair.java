package site.elven.remoting.common;

public class Pair<T1, T2> {
    private final T1 object1;
    private final T2 object2;

    public Pair(T1 t1, T2 t2) {
        this.object1 = t1;
        this.object2 = t2;
    }
    public T1 getObject1() { return object1; }
    public T2 getObject2() { return object2; }
}