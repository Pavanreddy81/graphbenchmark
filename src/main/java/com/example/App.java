package com.example;

import org.neo4j.driver.*;
//import org.neo4j.driver.Record;


public class App {

    public static void main(String[] args) {

        
        Driver driver = GraphDatabase.driver(
                "bolt://localhost:7687",
                AuthTokens.basic("neo4j", "Pavan@123"));

                        Session session = driver.session(SessionConfig.forDatabase("prac")
);
 System.out.println("Driver recognized successfully");

    }
}