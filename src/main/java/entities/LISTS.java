package entities;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

public record LISTS(String id, Map<String, List<String>> data) {
//    private final Lock lock = new ReentrantLock();
//    private final Condition threadCondition = lock.newCondition();
//    public LISTS(String id, Map<String, List<String>> data){
//        this(id, data, new ReentrantLock(), )
//    }
    public void rPush(String listKey, List<String> vals) {
        List<String> arrays = data.getOrDefault(listKey, new ArrayList<>());
        arrays.addAll(vals);
        data.put(listKey, arrays);
    }

    public boolean containsKey(String listKey){
        return data.containsKey(listKey);
    }

    public void lPush(String listKey, List<String> vals) {
        List<String> arrays = data.getOrDefault(listKey, new ArrayList<>());
        for (String val : vals) {
            arrays.addFirst(val);
        }
        data.put(listKey, arrays);
    }

    public String lRange(String listKey, int start, int stop) {
        StringBuilder builder = new StringBuilder();
        if (!data.containsKey(listKey) || data.get(listKey).isEmpty()) return "*0\r\n";
        List<String> arrayVal = data.get(listKey);
        if (start < 0) {
            if (Math.abs(start) > arrayVal.size()) start = 0;
            else start = arrayVal.size() + start;
        }
        if (stop < 0) {
            if (Math.abs(stop) > arrayVal.size()) stop = 0;
            else stop = arrayVal.size() + stop;
        }

        if (start >= stop) return "*0\r\n";
        if (stop > arrayVal.size()) stop = arrayVal.size() - 1;
        builder.append("*").append(stop - start + 1).append("\r\n");
        while (start <= stop) {
            String val = arrayVal.get(start);
            builder.append("$")
                    .append(val.length())
                    .append("\r\n")
                    .append(val)
                    .append("\r\n");
            start++;
        }
        return builder.toString();
    }

    public String lLen(String listKey) {
        if (!data.containsKey(listKey) || data.get(listKey).isEmpty()) return ":0\r\n";
        return ":" + data.get(listKey).size() + "\r\n";
    }

    public String lPop(String listKey) {
        return lPop(listKey, 0);
    }

    public String lPop(String listKey, int removeLength) {
        if (!data.containsKey(listKey) || data.get(listKey).isEmpty()) return "$-1\r\n";
        List<String> arrayVal = data.get(listKey);
        if (removeLength == 0) {
            String removeData = arrayVal.removeFirst();
            return "$" + removeData.length() + "\r\n" + removeData + "\r\n";
        }
        StringBuilder builder = new StringBuilder();
        builder.append("*")
                .append(removeLength)
                .append("\r\n");
        int count=0;
        while(count< removeLength){
            String removeData = arrayVal.removeFirst();
            builder.append("$")
                    .append(removeData.length())
                    .append("\r\n")
                    .append(removeData)
                    .append("\r\n");
            count++;
        }

        return builder.toString();
    }

    public String bLpop(String listKey, int removeLength , int expiredTime, Lock lock, Condition threadCondition)  {
        data.computeIfAbsent(listKey, k -> new ArrayList<>());
        if (!data.get(listKey).isEmpty()) return lPop(listKey,removeLength);

        lock.lock();
        System.out.println("waiting");
        try {
            threadCondition.await();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }finally {
            lock.unlock();
        }
        System.out.println("processing");
        return "";
    }
}
