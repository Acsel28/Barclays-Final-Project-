package com.barclays.trade.service;

import com.barclays.trade.repository.*;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;
import java.util.*;
import java.util.stream.Collectors;
import static com.barclays.trade.service.AnalyticsData.*;

@Service
public class QueryService {
    public record Page<T>(List<T> content, long totalElements, int totalPages, int currentPage, int pageSize) {}
    private final TradeRepository trades;
    private final ExceptionRepository exceptions;
    private final ConfirmationRepository confirmations;
    public QueryService(TradeRepository trades,ExceptionRepository exceptions,ConfirmationRepository confirmations) {
        this.trades=trades; this.exceptions=exceptions; this.confirmations=confirmations;
    }
    public static <T> Page<T> page(List<T> rows,int page,int size) {
        if (page<0 || size<1 || size>200) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Page must be nonnegative and size between 1 and 200.");
        long start=(long)page*size;
        var content=start>=rows.size()?List.<T>of():rows.subList((int)start,(int)Math.min(rows.size(),start+size));
        return new Page<>(List.copyOf(content),rows.size(),(int)Math.ceil(rows.size()/(double)size),page,size);
    }
    public Object trades(Map<String,String> filters) {
        Set<String> fields=Set.of("tradeId","receivedAt","updatedAt","productType","status","notionalAmount","tradeDate");
        String sort=filters.getOrDefault("sortBy","receivedAt");
        if (!fields.contains(sort)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Unsupported trade sort field.");
        String direction=filters.getOrDefault("direction","desc");
        if (!Set.of("asc","desc").contains(direction)) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Direction must be asc or desc.");
        String status=filters.getOrDefault("processingStatus",filters.getOrDefault("status",""));
        status=switch(status) {case "STP_PASSED" -> "STP_APPROVED";case "EXCEPTION_CREATED" -> "EXCEPTION";default -> status;};
        if (!status.isBlank() && !Set.of("RECEIVED","ENRICHED","STP_APPROVED","CONFIRMED","EXCEPTION").contains(status))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Unsupported processing status.");
        String finalStatus=status;
        String confirmationStatus=filters.getOrDefault("confirmationStatus","");
        if (!confirmationStatus.isBlank() && !Set.of("PENDING","GENERATED","FAILED","SENT","ACKNOWLEDGED","DISPUTED").contains(confirmationStatus))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Unsupported confirmation status.");
        var confirmationRows=confirmationStatus.isBlank()?List.<Map<String,Object>>of():confirmations.findAll();
        Set<String> anyConfirmationTrades="PENDING".equals(confirmationStatus)?confirmationRows.stream().map(c->text(c,"tradeId")).collect(Collectors.toSet()):Set.of();
        Set<String> confirmationTrades=confirmationStatus.isBlank()?null:
                confirmationRows.stream().filter(c -> match(c,"status",filters.get("confirmationStatus")))
                        .map(c -> text(c,"tradeId")).collect(Collectors.toSet());
        inDates("",filters.get("tradeDateFrom"),filters.get("tradeDateTo"));
        String query=filters.getOrDefault("search","").toLowerCase(Locale.ROOT);
        var data=trades.findAll().stream().filter(t -> (text(t,"tradeId")+" "+text(t,"sourceSystemTradeId")).toLowerCase(Locale.ROOT).contains(query))
                .filter(t -> match(t,"productType",filters.get("productType")) && match(t,"status",finalStatus))
                .filter(t -> confirmationTrades==null || confirmationTrades.contains(text(t,"tradeId")) || ("PENDING".equals(confirmationStatus) && !anyConfirmationTrades.contains(text(t,"tradeId"))))
                .filter(t -> inDates(text(object(t.get("tradeDetails")),"tradeDate"),filters.get("tradeDateFrom"),filters.get("tradeDateTo")))
                .sorted(comparator(sort,direction)).toList();
        return optionalPage(data,filters);
    }
    private static Comparator<Map<String,Object>> comparator(String field,String direction) {
        Comparator<Map<String,Object>> comparator;
        if ("notionalAmount".equals(field))
            comparator=Comparator.comparing(t -> number(object(object(t.get("tradeDetails")).get("economics")).get("notionalAmount")),Comparator.nullsLast(Double::compareTo));
        else comparator=Comparator.comparing(t -> field.equals("tradeDate")?text(object(t.get("tradeDetails")),"tradeDate"):text(t,field));
        if (direction.equals("desc")) comparator=comparator.reversed();
        return comparator.thenComparing(t -> text(t,"tradeId"));
    }
    public Object exceptions(Map<String,String> filters) {
        String query=filters.getOrDefault("search","").toLowerCase(Locale.ROOT);
        String category=filters.get("category");
        if ("MISSING_STATIC_DATA".equals(category)) category="MISSING_STATIC_REFERENCE_DATA";
        String finalCategory=category;
        validateEnum(filters.get("status"),com.barclays.trade.enums.ExceptionStatus.class,"status");
        validateEnum(finalCategory,com.barclays.trade.enums.ExceptionCategory.class,"category");
        validateEnum(filters.getOrDefault("priority",filters.get("severity")),com.barclays.trade.enums.Priority.class,"priority");
        String queue=filters.getOrDefault("assignedQueue","").replace(' ','_');
        var data=exceptions.findAll().stream()
                .filter(e -> (text(e,"exceptionId")+" "+text(e,"tradeId")+" "+text(e,"description")).toLowerCase(Locale.ROOT).contains(query))
                .filter(e -> match(e,"category",finalCategory) && match(e,"status",filters.get("status"))
                        && match(e,"priority",filters.getOrDefault("priority",filters.get("severity"))) && match(e,"ownerQueue",queue))
                .sorted(Comparator.comparing((Map<String,Object> e)->text(e,"createdAt")).reversed()).toList();
        return optionalPage(data,filters);
    }
    public Map<String,Object> exceptionSummary() {
        var rows=exceptions.findAll();
        return Map.of("total",rows.size(),"unresolved",rows.stream().filter(AnalyticsData::unresolved).count(),
                "byCategory",count(rows,"category"),"byPriority",count(rows,"priority"),"byStatus",count(rows,"status"));
    }
    public Map<String,Object> tradeAnalytics() {
        var rows=trades.findAll();
        return Map.of("total",rows.size(),"byProduct",count(rows,"productType"),"byStatus",count(rows,"status"));
    }
    private static Map<String,Long> count(List<Map<String,Object>> rows,String field) {
        return rows.stream().collect(Collectors.groupingBy(t->text(t,field),TreeMap::new,Collectors.counting()));
    }
    private static void validateEnum(String value,Class<? extends Enum<?>> type,String label) {
        if (value==null || value.isBlank()) return;
        if (Arrays.stream(type.getEnumConstants()).noneMatch(e->e.name().equals(value)))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid "+label+".");
    }
    private static boolean match(Map<String,Object> row,String key,String value) {
        return value==null || value.isBlank() || value.equalsIgnoreCase(text(row,key));
    }
    private static boolean inDates(String value,String from,String to) {
        try {
            if (from!=null && !from.isBlank()) java.time.LocalDate.parse(from);
            if (to!=null && !to.isBlank()) java.time.LocalDate.parse(to);
        } catch (RuntimeException error) {throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Dates must use YYYY-MM-DD.");}
        if (from!=null && !from.isBlank() && to!=null && !to.isBlank() && from.compareTo(to)>0)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"From date cannot be after to date.");
        return (from==null || from.isBlank() || value.compareTo(from)>=0) && (to==null || to.isBlank() || (!value.isBlank() && value.compareTo(to)<=0));
    }
    private static Object optionalPage(List<Map<String,Object>> rows,Map<String,String> params) {
        if (!params.containsKey("page") && !params.containsKey("size")) return rows;
        try {return page(rows,Integer.parseInt(params.getOrDefault("page","0")),Integer.parseInt(params.getOrDefault("size","20")));}
        catch (NumberFormatException error) {throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Page and size must be integers.");}
    }
}
